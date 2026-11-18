// -*- mode: Bluespec; -*-
// M23j2: 表定義の変更の床の範囲と、床に断られた後の Worker の読み取り時刻 (未解決の問題 37 と 53 の境目。M23j の続き)
//
// 2026-11-18 に書いた。実装より先に書いたモデルである。設計は docs/design-refresh-across-move.md の「不変条件 E の実装」にある。
//
// 背景。3 回目の実装の 2 つ目の切れ (不変条件 B、C、D) は、残した行イメージ (渡した行と残した版) に表定義の変更を当てる規則 (RESHAPE) を
// 入れる前に、古い読みの答える経路を開けた。そこで、渡した行か残した版を持つシャードは、表の形を変える commit を適用したときに、その表の
// 床を、適用した時刻に置いた (イメージの床)。ほかのシャードの床は、変更ログにあるその表の確定の時刻の最大 (M23j の m23j_exact_*) である。
// この床は、そのシャードの、その表の読みの全部に掛かり、イメージを使わない読みも断った。この切れは、M23j に答えのない 2 つを尋ねる。
//   (1) 床を、シャードごとに混ぜる形 (イメージを持つシャードだけが適用した時刻) で、M23j の m23jSafe は保たれるか。床を、イメージで答える
//       読み (前の持ち主の答えと、持ち主が重ねる残した版) にだけ掛け、自分の行を戻す読みには変更ログの床だけを使う形ではどうか。
//   (2) Worker は、床に断られた後、どの条件で読み取り時刻 T を取り直してよいか。
// どちらも、M23j と M23f の本体を写して足した (M23l と同じ作り方。Quint は、取り込んだ module の手を差し替えられない)。写しは、足した定数を
// 前の形にすると、元のモデルと同じ到達状態数になる (m23j2_calib_rename と m23j2_calib_exact、m23j2_retake_calib)。
//
// ---- 1 つ目の本体 (m23j2_core): 床の範囲 ----
// M23j の舞台と手のままである。足したものは 3 つである。
//   FLOOR = 4   シャードごとに混ぜる。床を 2 つに分けて持つ。floor は変更ログの床 (FLOOR = 3 と同じ値)、imgFloor はイメージの床で、commit を
//               適用したときに、渡した行か残した版を持っていれば、適用した時刻に置く (foundation-4 の ccc1c85 の applyStep)。ほかの FLOOR では、
//               imgFloor は 0 のままで、M23j と同じである。
//   SCOPE       床を見る読み。0: どの読みも、そのシャードの 2 つの床の大きいほうを見る (ccc1c85)。1: イメージの床は、イメージで答える読みだけが
//               見る。前の持ち主は、渡した行を答えるので、2 つの床を見る。持ち主は、尋ねた部分に重ねる残した版のために、イメージの床を見る。
//               自分の行を戻す読みは、変更ログの床だけを見る。
//   OWNER_CHECK  持ち主が、尋ねた部分に、自分の床を見る (ccc1c85 の assertReadable)。M23j の持ち主は見ない
//   FORMER_CHECK 前の持ち主が、尋ねられたときに、自分の床を見る。M23j の前の持ち主は、いつも見る。false は赤 (formerSkipsFloor)
//
// ---- 2 つ目の本体 (m23j2_retake_core): 床に断られた後の T ----
// M23f の舞台と手のままである。足したものは 3 つである。
//   シャードの床 fl。シャード d の、表の形を変える commit (raise) が、fl(d) を、その時刻に上げる。シャードは、fl(d) より小さい T の読みを、
//     `read too old: moved at fl(d)` で断る (K_FLOOR)。T を進める確かめ (refresh) も、窓の下限が、記録した区間の持ち主の床より小さければ通らない
//     (実装の refresh の床の確かめ)。
//   Worker は、K_FLOOR を、fresh を付けて送った要求なら moved at と同じに扱う (T を進める確かめを始め、進めても進められなくても、送り直す)。
//     fresh を付けずに送った要求の K_FLOOR は、文の失敗である (RETAKE = 0。いまのコード)。
//   RETAKE      文の失敗の代わりに、T を取り直す (読んだ答えを捨て、T を今の時計にして、文を計画し直す)。1: 取引が、この文の前に何も読んで
//               いないとき (PRIOR が空) だけ。2: 赤。前の文で読んだ取引も、確かめずに取り直す
//
// invariant (1 つ目の本体。M23j と同じ)
//   readAtT、noRestoreAcross、imagesMatch、staleOnlyAfterCommit (m23jSafe)、floorNeeded (m23jExact)
// invariant (2 つ目の本体。M23f と同じものと、足したもの)
//   noRegionTwice、noRegionDropped、readAtT、priorHolds、boundedRestarts (stmtSafe)。読むだけの取引では、readAtT と priorHolds が
//   直列化可能であることと同じである (M23f)。
//   boundedRetakes   取り直す回数は、床を上げた回数以下である
//   pristineNeverFails 何も読んでいない取引の文は、床で失敗しない
// temporal
//   stmtEnds         文は、いつか揃うか、失敗する。stmtAnswers: 何も読んでいない取引の文は、いつか揃う
module m23j2_core {
  const KIND: int
  const RESHAPE: bool
  const CHAIN_EPOCH: bool
  const FLOOR: int
  const SCOPE: int
  const OWNER_CHECK: bool
  const FORMER_CHECK: bool
  const ROWS0: Set[bool]
  const HAS_Y: bool
  const WRITES_N: int
  const GCS: int

  pure val P = 1
  pure val C = 2
  pure val SHARDS = Set(1, 2)
  pure val NONE = -1
  pure val FLYING = 8
  pure val APPLIED = 9
  pure val RENAME = 1
  pure val RECREATE = 2
  pure val ADDCOL = 3
  pure val YW = 20
  pure val IDLE = 0
  pure val ACTIVE = 1
  pure val DONE = 2
  pure val FAILED = 3
  pure val WHY_SCHEMA = 1
  pure val WHY_OLD = 2
  pure val WHY_FLOOR = 3

  type Img = { tag: int, w: int }
  type Entry = { c: int, w: int, before: int, tag: int }
  type Ver = { c: int, w: int, tag: int }
  type Intent = { where: int, pts: int, c: int, pushed: int }
  type Txn = { st: int, pe: int, T: int, seen: int }
  type Ghost = {
    bad: bool, restored: bool, mismatch: bool, floorUnneeded: bool, why: int,
    handedReshaped: bool, keptReshaped: bool, usedHanded: bool, usedKept: bool, formerBelow: bool, childBelow: bool,
    ownBelowImg: bool,          // 自分の行を戻す読みが、そのシャードのイメージの床より小さい T で答えた
    imgRefused: bool,           // イメージの床だけが断った (変更ログの床だけなら答えた)
  }

  var now: int
  var d: int
  var ep: int -> int
  var appliedAt: int -> int
  var floor: int -> int           // 変更ログの床
  var imgFloor: int -> int        // イメージの床 (FLOOR = 4 だけ)
  var low: int -> int
  var gcs: int
  var log: int -> Set[Entry]
  var row: int -> Img
  var mvd: int
  var m: int
  var handed: Img
  var kept: Set[Ver]
  var y: Intent
  var wN: int
  var vers: Set[Ver]
  var x: Txn
  var g: Ghost

  pure def max(a: int, b: int): int = if (a > b) a else b
  pure val noRow: Img = { tag: 0, w: NONE }

  // 足した: r0 は、行が初めに P にあるか (M23j では、いつもある)。ないと、Y が行を作り、P は、その行を渡した行として持たない (グループに
  // 行のない intent だけが運ばれる形)。P がイメージを持たないので、イメージの床は、持ち主の残した版にしか届かない
  action initWith(r0: bool): bool = all {
    now' = 0, d' = 0, ep' = SHARDS.mapBy(_ => 0), appliedAt' = SHARDS.mapBy(_ => 0),
    floor' = SHARDS.mapBy(_ => 0), imgFloor' = SHARDS.mapBy(_ => 0), low' = SHARDS.mapBy(_ => 0), gcs' = 0,
    log' = SHARDS.mapBy(_ => Set()),
    row' = Map(P -> (if (r0) { tag: 0, w: 0 } else noRow), C -> noRow),
    mvd' = 0, m' = 0, handed' = noRow, kept' = Set(),
    y' = { where: 0, pts: 0, c: 0, pushed: 0 }, wN' = 0,
    vers' = Set({ c: 0, w: if (r0) 0 else NONE, tag: 0 }),
    x' = { st: IDLE, pe: 0, T: 0, seen: NONE },
    g' = { bad: false, restored: false, mismatch: false, floorUnneeded: false, why: 0, handedReshaped: false, keptReshaped: false,
           usedHanded: false, usedKept: false, formerBelow: false, childBelow: false, ownBelowImg: false, imgRefused: false },
  }
  action init = { nondet r0 = oneOf(ROWS0) initWith(r0) }
  action keepDdl = all { d' = d, ep' = ep, appliedAt' = appliedAt, floor' = floor, imgFloor' = imgFloor }
  action keepGc = all { low' = low, gcs' = gcs }
  action keepMove = all { mvd' = mvd, m' = m, handed' = handed }

  def holder: int = if (mvd == 0) P else if (mvd == 1) 0 else C
  def yAt(s: int): bool = y.where == s
  def yOpen: bool = y.where == P or y.where == C or y.where == FLYING

  // ---- 書き手 (M23j と同じ) ----
  action wWrite = all {
    wN < WRITES_N, holder != 0, ep.get(holder) != 1, not(yAt(holder)),
    val h = holder
    val c = now + 1
    val tag = if (ep.get(h) == 2) 1 else 0
    val w = 11 + wN
    all {
      now' = c, wN' = wN + 1,
      log' = log.setBy(h, es => es.union(Set({ c: c, w: w, before: row.get(h).w, tag: tag }))),
      row' = row.set(h, { tag: tag, w: w }),
      vers' = vers.union(Set({ c: c, w: w, tag: tag })),
      kept' = kept, y' = y, x' = x, g' = g, keepDdl, keepGc, keepMove,
    }
  }
  action yPrepare = all {
    HAS_Y, y.where == 0, d == 0, mvd == 0,
    now' = now + 1, y' = { where: P, pts: now + 1, c: 0, pushed: 0 },
    log' = log, row' = row, kept' = kept, wN' = wN, vers' = vers, x' = x, g' = g, keepDdl, keepGc, keepMove,
  }
  action yDecide(c: int): bool = all {
    yOpen, y.c == 0, c >= y.pts, c > y.pushed, c <= now,
    y' = y.with("c", c), vers' = vers.union(Set({ c: c, w: YW, tag: 0 })),
    now' = now, log' = log, row' = row, kept' = kept, wN' = wN, x' = x, g' = g, keepDdl, keepGc, keepMove,
  }
  action yPhase2 = all {
    y.where == P or y.where == C, y.c > 0,
    val s = y.where
    all {
      log' = log.setBy(s, es => es.union(Set({ c: y.c, w: YW, before: row.get(s).w, tag: 0 }))),
      row' = row.set(s, { tag: row.get(s).tag, w: YW }),
      kept' = if (s == C and y.c < m) kept.union(Set({ c: y.c, w: YW, tag: 0 })) else kept,
      y' = y.with("where", APPLIED),
      now' = now, wN' = wN, vers' = vers, x' = x, g' = g, keepDdl, keepGc, keepMove,
    }
  }

  // ---- 表定義の変更 ----
  action prepareOp = all {
    d == 0, mvd != 1,
    d' = 1,
    now' = now, ep' = ep, appliedAt' = appliedAt, floor' = floor, imgFloor' = imgFloor, log' = log, row' = row, kept' = kept, y' = y, wN' = wN,
    vers' = vers, x' = x, g' = g, keepGc, keepMove,
  }
  action applyPrepare(s: int): bool = all {
    d >= 1, ep.get(s) == 0, not(yAt(s)),
    ep' = ep.set(s, 1),
    now' = now, d' = d, appliedAt' = appliedAt, floor' = floor, imgFloor' = imgFloor, log' = log, row' = row, kept' = kept, y' = y, wN' = wN,
    vers' = vers, x' = x, g' = g, keepGc, keepMove,
  }
  action commitOp = all {
    d == 1, SHARDS.forall(s => ep.get(s) >= 1),
    d' = 2,
    now' = now, ep' = ep, appliedAt' = appliedAt, floor' = floor, imgFloor' = imgFloor, log' = log, row' = row, kept' = kept, y' = y, wN' = wN,
    vers' = vers, x' = x, g' = g, keepGc, keepMove,
  }
  pure def reshaped(i: Img): Img = if (i.w == NONE or i.tag == 1) i else if (KIND == RECREATE) { tag: 1, w: NONE } else { tag: 1, w: i.w }
  // 変更ログの床 (M23j の floorAfter。FLOOR = 4 は 3 と同じ値)
  def floorAfter(s: int, f: int): int =
    val logged = log.get(s)
    if (FLOOR == 0) f
    else if (FLOOR == 1) (if (logged == Set()) floor.get(s) else f)
    else if (FLOOR == 3 or FLOOR == 4) logged.fold(floor.get(s), (a, e) => max(a, e.c))
    else floor.get(s)
  // シャード s が、渡した行か残した版を持つ (ccc1c85 の retainsImagesOf。形は問わない)
  def holdsImages(s: int): bool = (s == P and handed.w != NONE) or (s == C and kept != Set())
  // イメージの床 (FLOOR = 4 だけ)
  def imgAfter(s: int, f: int): int = if (FLOOR == 4 and holdsImages(s)) max(imgFloor.get(s), f) else imgFloor.get(s)
  action applyCommit(s: int): bool = all {
    d == 2, ep.get(s) == 1,
    val f = now + 1
    val had = handed.w != NONE and handed.tag == 0
    all {
      now' = f, ep' = ep.set(s, 2), appliedAt' = appliedAt.set(s, f), floor' = floor.set(s, floorAfter(s, f)),
      imgFloor' = imgFloor.set(s, imgAfter(s, f)),
      row' = row.set(s, if (row.get(s).w == NONE) { tag: 1, w: NONE } else reshaped(row.get(s))),
      handed' = if (s == P and RESHAPE) reshaped(handed) else handed,
      kept' = if (s == C and RESHAPE) (if (KIND == RECREATE) Set() else kept.map(v => { ...v, tag: 1 })) else kept,
      g' = { ...g, handedReshaped: g.handedReshaped or (s == P and RESHAPE and had),
             keptReshaped: g.keptReshaped or (s == C and RESHAPE and kept != Set()) },
      d' = d, log' = log, mvd' = mvd, m' = m, y' = y, wN' = wN, vers' = vers, x' = x, keepGc,
    }
  }

  // ---- 移動 (M23j と同じ) ----
  action pull = all {
    mvd == 0, d == 0 or (d == 2 and ep.get(P) == 2),
    mvd' = 1, m' = now + 1, now' = now + 1,
    handed' = row.get(P), row' = row.set(P, { tag: row.get(P).tag, w: NONE }),
    y' = if (yAt(P)) y.with("where", FLYING) else y,
    log' = log, kept' = kept, wN' = wN, vers' = vers, x' = x, g' = g, keepDdl, keepGc,
  }
  action recv = all {
    mvd == 1,
    val catchUp = ep.get(P) == 2 and ep.get(C) < 2
    val f = now + 1
    all {
      mvd' = 2, m' = m, handed' = handed,
      row' = row.set(C, handed),
      y' = if (y.where == FLYING) y.with("where", C) else y,
      now' = if (catchUp) f else now,
      ep' = if (catchUp) ep.set(C, 2) else ep,
      appliedAt' = if (catchUp) appliedAt.set(C, f) else appliedAt,
      floor' = if (catchUp) floor.set(C, floorAfter(C, f)) else floor,
      imgFloor' = if (catchUp) imgFloor.set(C, imgAfter(C, f)) else imgFloor,
      d' = d, log' = log, kept' = kept, wN' = wN, vers' = vers, x' = x, g' = g, keepGc,
    }
  }

  action gc(s: int, v: int): bool = all {
    gcs < GCS, v > low.get(s), v <= now,
    low' = low.set(s, v), gcs' = gcs + 1,
    log' = log.setBy(s, es => es.filter(e => e.c > v)),
    now' = now, row' = row, kept' = kept, y' = y, wN' = wN, vers' = vers, x' = x, g' = g, keepDdl, keepMove,
  }

  // ---- 取引 X (読むだけ) ----
  action xBegin(pe: int, t: int): bool = all {
    x.st == IDLE, pe == 0 or d == 2, t <= now,
    x' = { st: ACTIVE, pe: pe, T: t, seen: NONE },
    now' = now, log' = log, row' = row, kept' = kept, y' = y, wN' = wN, vers' = vers, g' = g, keepDdl, keepGc, keepMove,
  }
  def truth(pe: int, t: int): int =
    vers.filter(v => v.c <= t and (KIND != RECREATE or v.tag == pe))
        .fold({ c: -1, w: NONE, tag: 0 }, (a, v) => if (v.c > a.c) v else a).w
  pure def found(i: Img, pe: int): bool = i.w != NONE and (KIND != RENAME or i.tag == pe)
  // シャード s の 2 つの床の大きいほうと、イメージの床。noImg なら、イメージの床を 0 とする (imgRefused を決める)
  def bothOf(s: int, noImg: bool): int = if (noImg) floor.get(s) else max(floor.get(s), imgFloor.get(s))
  def imgOf(s: int, noImg: bool): int = if (noImg) 0 else imgFloor.get(s)
  // 床が断るか。尋ねる読みでは、前の持ち主が (FORMER_CHECK)、2 つの床を見る。持ち主は (OWNER_CHECK)、SCOPE = 0 なら 2 つの床を、1 なら
  // イメージの床だけを見る。自分の行を戻す読みは、戻すものがあるときだけ、SCOPE = 0 なら 2 つの床を、1 なら変更ログの床だけを見る
  def hitBy(ask: bool, h: int, after: Set[Entry], t: int, noImg: bool): bool =
    if (ask)
      (FORMER_CHECK and t < bothOf(P, noImg)) or (OWNER_CHECK and t < (if (SCOPE == 0) bothOf(C, noImg) else imgOf(C, noImg)))
    else
      after != Set() and t < (if (SCOPE == 0) bothOf(h, noImg) else floor.get(h))
  action xRead = all {
    x.st == ACTIVE, holder != 0,
    val h = holder
    val ask = mvd == 2 and x.T < m
    val src = if (ask) P else h
    all {
      x.pe == 0 or ep.get(h) == 2,
      not(ask and CHAIN_EPOCH and x.pe == 1 and ep.get(P) < 2),
      not(yAt(h) and y.c > 0 and y.c <= x.T),
      val stale = x.pe == 0 and (ep.get(h) == 2 or (ask and CHAIN_EPOCH and ep.get(P) == 2))
      val old = x.T < low.get(h) or (ask and x.T < low.get(P))
      val after = log.get(src).filter(e => e.c > x.T)
      val hit = hitBy(ask, h, after, x.T, false)
      val first = after.fold({ c: 1000, w: NONE, before: NONE, tag: 0 }, (a, e) => if (e.c < a.c) e else a)
      val base = if (ask) handed else row.get(h)
      val rolled = if (after == Set()) base else { tag: first.tag, w: first.before }
      val over = if (ask) kept.filter(v => v.c <= x.T and found({ tag: v.tag, w: v.w }, x.pe)) else Set()
      val top = over.fold({ c: -1, w: NONE, tag: 0 }, (a, v) => if (v.c > a.c) v else a)
      val img = if (over != Set()) { tag: top.tag, w: top.w } else rolled
      val v = if (found(img, x.pe)) img.w else NONE
      val why = if (stale) WHY_SCHEMA else if (old) WHY_OLD else if (hit) WHY_FLOOR else 0
      all {
        x' = if (why != 0) x.with("st", FAILED) else { ...x, st: DONE, seen: v },
        y' = if (why == 0 and yAt(h) and y.c == 0 and y.pts <= x.T) y.with("pushed", max(y.pushed, x.T)) else y,
        g' = if (why != 0) { ...g, why: why, floorUnneeded: g.floorUnneeded or (why == WHY_FLOOR and not(after.exists(e => e.tag != x.pe))),
                             imgRefused: g.imgRefused or (why == WHY_FLOOR and not(hitBy(ask, h, after, x.T, true))) }
             else { ...g, bad: g.bad or v != truth(x.pe, x.T),
                    restored: g.restored or (over == Set() and after != Set() and first.tag != x.pe),
                    mismatch: g.mismatch or (KIND == ADDCOL and img.w != NONE and img.tag != x.pe),
                    usedHanded: g.usedHanded or (ask and over == Set() and after == Set() and g.handedReshaped and v != NONE),
                    usedKept: g.usedKept or (over != Set() and g.keptReshaped),
                    formerBelow: g.formerBelow or (x.pe == 1 and ask and x.T < appliedAt.get(P)),
                    childBelow: g.childBelow or (x.pe == 1 and not(ask) and h == C and x.T < appliedAt.get(C)),
                    ownBelowImg: g.ownBelowImg or (not(ask) and after != Set() and x.T < imgFloor.get(h)) },
        now' = now, log' = log, row' = row, kept' = kept, wN' = wN, vers' = vers, keepDdl, keepGc, keepMove,
      }
    }
  }

  action step = any {
    wWrite, yPrepare, yPhase2, prepareOp, commitOp, pull, recv, xRead,
    { nondet c = oneOf(1.to(8)) yDecide(c) },
    { nondet s = oneOf(SHARDS) any { applyPrepare(s), applyCommit(s) } },
    { nondet s = oneOf(SHARDS) nondet v = oneOf(1.to(8)) gc(s, v) },
    { nondet pe = oneOf(Set(0, 1)) nondet t = oneOf(0.to(8)) xBegin(pe, t) },
  }

  // ---- 不変条件 (M23j と同じ) ----
  val readAtT = not(g.bad)
  val noRestoreAcross = not(g.restored)
  val imagesMatch = not(g.mismatch)
  val floorNeeded = not(g.floorUnneeded)
  val staleOnlyAfterCommit = g.why != WHY_SCHEMA or (x.pe == 0 and d == 2)
  val m23jSafe = and { readAtT, noRestoreAcross, imagesMatch, staleOnlyAfterCommit }
  val m23jExact = m23jSafe and floorNeeded

  // ---- witness ----
  val witnessHandedAcrossDdl = not(x.st == DONE and g.usedHanded)
  val witnessKeptAcrossDdl = not(x.st == DONE and g.usedKept)
  // イメージの床を持つシャードが、自分の行を戻す読みに、その床より小さい T で答える (SCOPE = 1 で、イメージの床が自分の行の読みを断らない)
  val witnessOwnBelowImageFloor = not(x.st == DONE and g.ownBelowImg)
  // イメージの床だけが読みを断る (変更ログの床だけなら答えた。ccc1c85 の、前は答えた読みが断られる形)
  val witnessImageFloorRefuses = not(x.st == FAILED and g.imgRefused)
  // 変更ログの床が、前の形の before-image を戻すことになる読みを断る
  val witnessFloorRefuses = not(x.st == FAILED and g.why == WHY_FLOOR and not(g.floorUnneeded))
}

// ---- 写しの確かめ: M23j と同じ定数で、同じ到達状態数になる ----------------------------------------------------------------------
module m23j2_calib_rename {
  import m23j2_core(KIND = 1, RESHAPE = true, CHAIN_EPOCH = true, FLOOR = 1, SCOPE = 0, OWNER_CHECK = false, FORMER_CHECK = true,
                    ROWS0 = Set(true), HAS_Y = false, WRITES_N = 2, GCS = 1).*
}
module m23j2_calib_exact {
  import m23j2_core(KIND = 1, RESHAPE = true, CHAIN_EPOCH = true, FLOOR = 3, SCOPE = 0, OWNER_CHECK = false, FORMER_CHECK = true,
                    ROWS0 = Set(true), HAS_Y = false, WRITES_N = 2, GCS = 1).*
}

// ---- 問い (1): 不変条件 E の前の床。イメージに変更を当てない (RESHAPE = false) ----------------------------------------------------

// (1a) 床をシャードごとに混ぜる (ccc1c85)。イメージを持つシャードは適用した時刻、ほかは変更ログの床。どの読みも 2 つの大きいほうを見て、
// 持ち主は尋ねた部分にも自分の床を見る。書き手 W 2 つと Y、切り詰め 1 回
module m23j2_mixed_rename {
  import m23j2_core(KIND = 1, RESHAPE = false, CHAIN_EPOCH = true, FLOOR = 4, SCOPE = 0, OWNER_CHECK = true, FORMER_CHECK = true,
                    ROWS0 = Set(true, false), HAS_Y = true, WRITES_N = 2, GCS = 1).*
  // ccc1c85 の形。範囲が C へ動いた後で RENAME TO が commit される。P は渡した行を持つので、適用した時刻に床を置き、DDL の後の計画の、
  // 移動の前の T の読みを断る (変更ログの床だけなら答えた)
  run refusedTest =
    initWith(true).then(pull).then(recv)
        .then(prepareOp).then(applyPrepare(P)).then(applyPrepare(C)).then(commitOp)
        .then(applyCommit(P)).then(applyCommit(C))
        .expect(floor.get(P) == 0 and imgFloor.get(P) == 2)
        .then(xBegin(1, 0)).then(xRead)
        .expect(x.st == FAILED and g.why == WHY_FLOOR and g.imgRefused and m23jSafe)
}
module m23j2_mixed_recreate {
  import m23j2_core(KIND = 2, RESHAPE = false, CHAIN_EPOCH = true, FLOOR = 4, SCOPE = 0, OWNER_CHECK = true, FORMER_CHECK = true,
                    ROWS0 = Set(true, false), HAS_Y = true, WRITES_N = 2, GCS = 1).*
}
module m23j2_mixed_addcol {
  import m23j2_core(KIND = 3, RESHAPE = false, CHAIN_EPOCH = true, FLOOR = 4, SCOPE = 0, OWNER_CHECK = true, FORMER_CHECK = true,
                    ROWS0 = Set(true, false), HAS_Y = true, WRITES_N = 2, GCS = 1).*
}
// (1b) イメージの床を、イメージで答える読みにだけ掛ける。自分の行を戻す読みは、変更ログの床だけを見る
module m23j2_scope_rename {
  import m23j2_core(KIND = 1, RESHAPE = false, CHAIN_EPOCH = true, FLOOR = 4, SCOPE = 1, OWNER_CHECK = true, FORMER_CHECK = true,
                    ROWS0 = Set(true, false), HAS_Y = true, WRITES_N = 2, GCS = 1).*
}
module m23j2_scope_recreate {
  import m23j2_core(KIND = 2, RESHAPE = false, CHAIN_EPOCH = true, FLOOR = 4, SCOPE = 1, OWNER_CHECK = true, FORMER_CHECK = true,
                    ROWS0 = Set(true, false), HAS_Y = true, WRITES_N = 2, GCS = 1).*
}
module m23j2_scope_addcol {
  import m23j2_core(KIND = 3, RESHAPE = false, CHAIN_EPOCH = true, FLOOR = 4, SCOPE = 1, OWNER_CHECK = true, FORMER_CHECK = true,
                    ROWS0 = Set(true, false), HAS_Y = true, WRITES_N = 2, GCS = 1).*
}
// 赤: (1b) で、持ち主が、尋ねた部分に自分のイメージの床を見ない。重ねる残した版が前の名前のままで見つからない。P がイメージを持たない
// (行は Y が作り、P は行を渡していない) ので、P の床は、この読みに届かない
module m23j2_scope_red_owner_skips {
  import m23j2_core(KIND = 1, RESHAPE = false, CHAIN_EPOCH = true, FLOOR = 4, SCOPE = 1, OWNER_CHECK = false, FORMER_CHECK = true,
                    ROWS0 = Set(true, false), HAS_Y = true, WRITES_N = 0, GCS = 0).*
  run lostKeptTest =
    initWith(false).then(yPrepare)                                       // Y が、P に行を作る intent を置く (pts = 1)
        .then(pull).then(recv)                                           // intent だけが C へ運ばれる。m = 2
        .then(yDecide(1)).then(yPhase2)                                  // C が、受け持ち始める前の c = 1 で適用する。残した版
        .then(prepareOp).then(applyPrepare(P)).then(applyPrepare(C)).then(commitOp)
        .then(applyCommit(P)).then(applyCommit(C))
        .expect(imgFloor.get(P) == 0 and imgFloor.get(C) == 4 and floor.get(C) == 1)
        .then(xBegin(1, 1)).then(xRead)                                  // DDL の後の計画の、T = 1 の読み。C は P に尋ね、残した版を重ねる
        .expect(x.st == DONE and x.seen == NONE and not(readAtT))
}
// 赤: 同上を (1a) で。混ぜた形でも、持ち主の床だけが残した版を守る
module m23j2_mixed_red_owner_skips {
  import m23j2_core(KIND = 1, RESHAPE = false, CHAIN_EPOCH = true, FLOOR = 4, SCOPE = 0, OWNER_CHECK = false, FORMER_CHECK = true,
                    ROWS0 = Set(true, false), HAS_Y = true, WRITES_N = 0, GCS = 0).*
}
// 赤: (1a) で、前の持ち主が、尋ねられたときに床を見ない。渡した行が前の名前のままで見つからない
module m23j2_mixed_red_former_skips {
  import m23j2_core(KIND = 1, RESHAPE = false, CHAIN_EPOCH = true, FLOOR = 4, SCOPE = 0, OWNER_CHECK = true, FORMER_CHECK = false,
                    ROWS0 = Set(true), HAS_Y = false, WRITES_N = 2, GCS = 1).*
}

// ---- 不変条件 E の形 (この切れが入れるもの): イメージに変更を当て (RESHAPE)、尋ねが表の epoch を運び (CHAIN_EPOCH)、床はどのシャードも
// 変更ログの床 (FLOOR = 3) で、見るのは行を T まで戻すシャード (前の持ち主と、自分の行を戻す読み) だけである。持ち主は、尋ねた部分に床を
// 見ない (M23j のまま) ----------------------------------------------------------------------------------------------------------------
// m23j_exact_rename (書き手 W だけ) と m23j_exact_recreate (W と Y) は M23j にある。ここでは、残りの 2 つの種類に Y を入れる
module m23j2_exact_rename_y {
  import m23j2_core(KIND = 1, RESHAPE = true, CHAIN_EPOCH = true, FLOOR = 3, SCOPE = 0, OWNER_CHECK = false, FORMER_CHECK = true,
                    ROWS0 = Set(true, false), HAS_Y = true, WRITES_N = 2, GCS = 1).*
}
module m23j2_exact_addcol {
  import m23j2_core(KIND = 3, RESHAPE = true, CHAIN_EPOCH = true, FLOOR = 3, SCOPE = 0, OWNER_CHECK = false, FORMER_CHECK = true,
                    ROWS0 = Set(true, false), HAS_Y = true, WRITES_N = 2, GCS = 1).*
}
// 赤: 前の持ち主が、尋ねられたときに自分の床を見ない (formerSkipsFloor)。W が P で前の形で確定し、範囲が C へ動き、RENAME TO の後、DDL の
// 後の計画の、W より前の T の読みを C が P に尋ねる。P は、W の before-image (前の形) で、渡した行を戻す
module m23j2_red_former_skips_floor {
  import m23j2_core(KIND = 1, RESHAPE = true, CHAIN_EPOCH = true, FLOOR = 3, SCOPE = 0, OWNER_CHECK = false, FORMER_CHECK = false,
                    ROWS0 = Set(true), HAS_Y = false, WRITES_N = 2, GCS = 1).*
  run restoreTest =
    initWith(true).then(wWrite)                                                  // c = 1 (前の形)
        .then(pull).then(recv)                                           // m = 2
        .then(prepareOp).then(applyPrepare(P)).then(applyPrepare(C)).then(commitOp)
        .then(applyCommit(P)).then(applyCommit(C))
        .expect(floor.get(P) == 1)
        .then(xBegin(1, 0)).then(xRead)
        .expect(x.st == DONE and not(noRestoreAcross) and not(readAtT))
}
// 同上、作り直し。消した表の行の before-image が、新しい表の古い読みに出てくる
module m23j2_red_former_skips_floor_recreate {
  import m23j2_core(KIND = 2, RESHAPE = true, CHAIN_EPOCH = true, FLOOR = 3, SCOPE = 0, OWNER_CHECK = false, FORMER_CHECK = false,
                    ROWS0 = Set(true), HAS_Y = false, WRITES_N = 2, GCS = 1).*
}

// =================================================================================================================================
// 2 つ目の本体: 床に断られた後の、Worker の読み取り時刻 (M23f の写し)
// =================================================================================================================================
module m23j2_retake_core {
  const SNAPSHOT: int
  const DROP_ON_RESTART: bool
  const LAYS: Set[int]
  const PRIOR: Set[int]
  const MOVES_N: int
  const WRITES_N: int
  const OVERS_N: int
  const OTHER_SWAP: bool
  // 足した定数
  const FLOORS_N: int           // 床を上げる回数の上限 (0 なら M23f と同じ)
  const RETAKE: int             // 0: 文が失敗する (いまのコード)。1: 何も読んでいない取引なら T を取り直す。2: 赤。いつも取り直す

  pure val A = 1
  pure val B = 2
  pure val D = 3
  pure val SHARDS = Set(1, 2, 3)
  pure val REGIONS = Set(1, 2, 3)
  pure val Q_NONE = 0
  pure val Q_UNSENT = 1
  pure val Q_FLIGHT = 2
  pure val Q_SERVED = 3
  pure val Q_DONE = 4
  pure val Q_WAIT = 5
  pure val K_ANSWER = 1
  pure val K_MOVED = 2
  pure val K_NOTOWNER = 3
  pure val K_OVER = 4
  pure val K_FLOOR = 5          // 足した: 表定義の変更の床が断った (`read too old: moved at fl(d)`)
  pure val S_FAILED = 3         // 足した: 文が失敗した

  type Part = { d: int, r: int, v: int }
  type Req = { st: int, sent: bool, t: int, fresh: bool, claim: Set[int], kind: int, x: int, rows: Set[Part] }
  type Worker = {
    st: int, T: int, t0: int, cat: int, fresh: bool, rec: Set[int], prior: int -> int, ps: int, req: int -> Req, parts: Set[Part],
    adv: int, restarts: int, overs: int, advSwap: bool, passedSwap: bool, firstRestart: bool,
    retakes: int,               // 足した: T を取り直した回数
    hitFloor: bool,             // 足した (ghost): 床に断られた応答を受け取った
  }

  var now: int
  var commits: int -> Set[int]
  var route: int -> (int -> int)
  var meta: int
  var writes: int
  var fl: int -> int            // 足した: シャードの床
  var floors: int               // 足した: 床を上げた回数
  var w: Worker

  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def layout(i: int): int -> int = if (i == 0) REGIONS.mapBy(_ => A) else Map(1 -> A, 2 -> A, 3 -> B)
  pure val noReq: Req = { st: Q_NONE, sent: false, t: 0, fresh: false, claim: Set(), kind: 0, x: 0, rows: Set() }
  pure val unsent: Req = { ...noReq, st: Q_UNSENT }

  def regionsOf(v: int, d: int): Set[int] = REGIONS.filter(r => route.get(v).get(r) == d)
  def owner(r: int): int = route.get(meta).get(r)
  def newest(r: int): int = commits.get(r).fold(0, (a, c) => max(a, c))
  def valueAt(r: int, t: int): int = commits.get(r).filter(c => c <= t).fold(0, (a, c) => max(a, c))
  def planned(v: int): int -> Req = SHARDS.mapBy(d => if (regionsOf(v, d) != Set()) unsent else noReq)

  action initWith(lay: int): bool = all {
    now' = 0, commits' = REGIONS.mapBy(_ => Set()), route' = 0.to(MOVES_N).mapBy(_ => layout(lay)), meta' = 0, writes' = 0,
    fl' = SHARDS.mapBy(_ => 0), floors' = 0,
    w' = { st: 0, T: 0, t0: 0, cat: 0, fresh: true, rec: Set(), prior: REGIONS.mapBy(_ => -1), ps: 0, req: SHARDS.mapBy(_ => noReq),
           parts: Set(), adv: 0, restarts: 0, overs: 0, advSwap: false, passedSwap: false, firstRestart: false, retakes: 0, hitFloor: false },
  }
  action init = { nondet lay = oneOf(LAYS) initWith(lay) }
  action keepWorld = all { now' = now, commits' = commits, route' = route, meta' = meta, writes' = writes, fl' = fl, floors' = floors }

  // ---- 世界 ----
  action move(r: int, d: int): bool = all {
    meta < MOVES_N, d != owner(r),
    meta' = meta + 1, route' = route.set(meta + 1, route.get(meta).set(r, d)),
    now' = now, commits' = commits, writes' = writes, fl' = fl, floors' = floors, w' = w,
  }
  action write(r: int): bool = all {
    writes < WRITES_N,
    now' = now + 1, commits' = commits.set(r, commits.get(r).union(Set(now + 1))), writes' = writes + 1,
    route' = route, meta' = meta, fl' = fl, floors' = floors, w' = w,
  }
  // 足した: シャード d が、表の形を変える commit を適用し、床を、その時刻に上げる
  action raise(d: int): bool = all {
    floors < FLOORS_N,
    now' = now + 1, fl' = fl.set(d, now + 1), floors' = floors + 1,
    commits' = commits, route' = route, meta' = meta, writes' = writes, w' = w,
  }

  // ---- 取引と文 (M23f と同じ) ----
  action begin = all {
    w.st == 0,
    w' = { ...w, st: 1, T: now, t0: now, cat: meta, rec: PRIOR, ps: meta, req: planned(meta),
           prior: REGIONS.mapBy(r => if (PRIOR.contains(r)) valueAt(r, now) else -1) },
    keepWorld,
  }
  def mustRestart(d: int): bool =
    w.cat != w.ps and (SNAPSHOT == 1 or (SNAPSHOT == 3 and w.req.get(d).sent))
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
  action send(d: int): bool = all {
    w.st == 1, w.req.get(d).st == Q_UNSENT, not(mustRestart(d)),
    val v = if (SNAPSHOT == 2) w.ps else w.cat
    w' = { ...w, req: w.req.set(d, { ...noReq, st: Q_FLIGHT, sent: true, t: w.T, fresh: w.fresh, claim: regionsOf(v, d) }) },
    keepWorld,
  }

  // シャード d が答える。足した: claim を持っていて、T が自分の床より小さければ K_FLOOR (fresh によらない)
  action serve(d: int, over: bool): bool = all {
    w.req.get(d).st == Q_FLIGHT,
    val q = w.req.get(d)
    val owned = q.claim.forall(r => owner(r) == d)
    val x = q.claim.fold(0, (a, r) => max(a, newest(r)))
    val kind = if (not(owned)) K_NOTOWNER else if (q.t < fl.get(d)) K_FLOOR else if (q.fresh and x > q.t) K_MOVED
               else if (over) K_OVER else K_ANSWER
    all {
      not(over) or w.overs < OVERS_N,
      w' = { ...w, overs: if (kind == K_OVER) w.overs + 1 else w.overs,
             req: w.req.set(d, { ...q, st: Q_SERVED, kind: kind, x: if (kind == K_FLOOR) fl.get(d) else x,
                                 rows: q.claim.map(r => { d: d, r: r, v: valueAt(r, q.t) }) }) },
      keepWorld,
    }
  }

  // 足した: T を取り直す。読んだ答えと、この文の記録した読みを捨て、T を今の時計にして、文を計画し直す。前の文の読み (PRIOR) は残る
  def retaken: Worker = {
    ...w, T: now, fresh: true, rec: PRIOR, parts: Set(), ps: w.cat, req: planned(w.cat), retakes: w.retakes + 1, hitFloor: true,
  }
  // 足した: fresh を付けずに送った要求が、床で断られた。RETAKE で決める
  def floorFailed: Worker =
    if (RETAKE == 2 or (RETAKE == 1 and PRIOR == Set())) retaken else { ...w, st: S_FAILED, hitFloor: true }

  action recv(d: int): bool = all {
    w.st == 1, w.adv == 0, w.req.get(d).st == Q_SERVED,
    val q = w.req.get(d)
    val again = w.req.set(d, { ...q, st: Q_UNSENT })
    all {
      w' = if (q.kind == K_NOTOWNER) replanned(if (w.cat != w.ps) w.cat else meta, false)
           // 足した: 床の断り。fresh を付けて送った要求なら moved at と同じ (実装の Txn.call)。付けずに送った要求なら、文の失敗
           else if (q.kind == K_FLOOR and not(q.fresh)) floorFailed
           else if ((q.kind == K_MOVED or q.kind == K_FLOOR) and w.fresh and w.T < q.x)
             { ...w, adv: q.x, advSwap: false, hitFloor: w.hitFloor or q.kind == K_FLOOR, req: w.req.set(d, { ...q, st: Q_WAIT }) }
           else if (q.kind == K_MOVED or q.kind == K_FLOOR or q.kind == K_OVER or q.t < w.T) { ...w, hitFloor: w.hitFloor or q.kind == K_FLOOR, req: again }
           else { ...w, parts: w.parts.union(q.rows), rec: w.rec.union(q.claim), req: w.req.set(d, { ...q, st: Q_DONE }) },
      keepWorld,
    }
  }

  def refused: bool = w.rec.exists(r => route.get(w.cat).get(r) != owner(r))
  action advRefused = all {
    w.st == 1, w.adv > 0, refused,
    w' = { ...w, cat: meta, advSwap: true },
    keepWorld,
  }
  // 確かめが終わる。足した: 記録した区間の持ち主の床が、窓の下限 T より大きければ、通らない (実装の refresh の床の確かめ)
  action advEnd = all {
    w.st == 1, w.adv > 0, not(refused),
    val ok = w.rec.forall(r => not(commits.get(r).exists(c => c > w.T and c <= w.adv)) and fl.get(owner(r)) <= w.T)
    w' = { ...w, adv: 0, T: if (ok) w.adv else w.T, fresh: w.fresh and ok, passedSwap: w.passedSwap or (ok and w.advSwap),
           req: SHARDS.mapBy(d => if (w.req.get(d).st == Q_WAIT) { ...w.req.get(d), st: Q_UNSENT } else w.req.get(d)) },
    keepWorld,
  }
  action otherSwap = all {
    OTHER_SWAP, w.st == 1, w.cat < meta,
    w' = { ...w, cat: meta },
    keepWorld,
  }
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
    { nondet d = oneOf(SHARDS) raise(d) },
  }

  // ---- 不変条件 ----
  def answers(r: int): int = w.parts.filter(p => p.r == r).size()
  val noRegionTwice = REGIONS.forall(r => answers(r) <= 1)
  val noRegionDropped = w.st != 2 or REGIONS.forall(r => answers(r) >= 1)
  val readAtT = w.parts.forall(p => p.v == valueAt(p.r, w.T))
  val priorHolds = w.st == 0 or PRIOR.forall(r => w.prior.get(r) == valueAt(r, w.T))
  val boundedRestarts = w.restarts <= MOVES_N
  val stmtSafe = and { noRegionTwice, noRegionDropped, readAtT, priorHolds, boundedRestarts }
  // 足した
  val boundedRetakes = w.retakes <= FLOORS_N
  val pristineNeverFails = PRIOR != Set() or w.st != S_FAILED
  val retakeSafe = stmtSafe and boundedRetakes
  // 決めた形 (RETAKE = 1、何も読んでいない取引) が守るもの
  val retakeGreen = retakeSafe and pristineNeverFails

  // ---- witness ----
  // 床に断られた文が、取り直さずに、T を進める確かめで、後の T で揃う
  val witnessAdvancedPastFloor = not(w.st == 2 and w.hitFloor and w.retakes == 0 and w.T > w.t0)
  // 床に断られた文が、T を取り直して揃う
  val witnessRetook = not(w.st == 2 and w.retakes > 0)
  // 文が床で失敗する
  val witnessFloorFails = not(w.st == S_FAILED)

  // ---- 活性 ----
  val vars = (now, commits, route, meta, writes, fl, floors, w)
  temporal fairness = weakFair(workerStep, vars) and weakFair(shardStep, vars)
  temporal stmtEnds = fairness implies eventually(w.st == 2 or w.st == S_FAILED)
  temporal stmtAnswers = fairness implies eventually(w.st == 2)
}

// 写しの確かめ: 床を上げない (FLOORS_N = 0) と、M23f の m23f_green と同じ到達状態数になる (HEAVY)
module m23j2_retake_calib {
  import m23j2_retake_core(SNAPSHOT = 1, DROP_ON_RESTART = true, LAYS = Set(0, 1), PRIOR = Set(2), MOVES_N = 1, WRITES_N = 2, OVERS_N = 1,
                           OTHER_SWAP = true, FLOORS_N = 0, RETAKE = 0).*
}
// いまのコード (RETAKE = 0)。何も読んでいない取引の、2 つのシャードに送る文。床に断られた要求は、T を進める確かめで、後の T で答える。
// 確かめが通らなければ (A が答えた後に A の床が上がった)、文は失敗する
module m23j2_retake_today {
  import m23j2_retake_core(SNAPSHOT = 1, DROP_ON_RESTART = true, LAYS = Set(1), PRIOR = Set(), MOVES_N = 1, WRITES_N = 1, OVERS_N = 0,
                           OTHER_SWAP = false, FLOORS_N = 2, RETAKE = 0).*
  run failTest =
    initWith(1).then(begin)                                              // T = 0。A が区間 1 と 2、B が区間 3
        .then(send(A)).then(serve(A, false)).then(recv(A))             // A が T = 0 で答える
        .then(raise(B)).then(raise(A))                                  // B と A の床が 1 と 2 に上がる
        .then(send(B)).then(serve(B, false)).then(recv(B))             // B は床 1 で断る。fresh なので、T を進める確かめを始める
        .then(advEnd)                                                    // A の床 2 が窓の下限 0 より大きいので、通らない。fresh を外す
        .expect(w.T == 0 and not(w.fresh))
        .then(send(B)).then(serve(B, false)).then(recv(B))             // fresh なしの要求を、B が床で断る
        .expect(w.st == S_FAILED and not(pristineNeverFails) and stmtSafe)
}
// 決めた形 (RETAKE = 1)。何も読んでいない取引は、文の失敗の代わりに T を取り直す
module m23j2_retake_green {
  import m23j2_retake_core(SNAPSHOT = 1, DROP_ON_RESTART = true, LAYS = Set(1), PRIOR = Set(), MOVES_N = 1, WRITES_N = 1, OVERS_N = 0,
                           OTHER_SWAP = false, FLOORS_N = 2, RETAKE = 1).*
  run retakeTest =
    initWith(1).then(begin)
        .then(send(A)).then(serve(A, false)).then(recv(A))
        .then(raise(B)).then(raise(A))
        .then(send(B)).then(serve(B, false)).then(recv(B)).then(advEnd)
        .then(send(B)).then(serve(B, false)).then(recv(B))             // 取り直す。T = 2
        .expect(w.st == 1 and w.T == 2 and w.retakes == 1 and w.parts == Set())
        .then(send(A)).then(serve(A, false)).then(recv(A)).then(send(B)).then(serve(B, false)).then(recv(B)).then(finish)
        .expect(w.st == 2 and retakeSafe and pristineNeverFails)
}
// 同上。取引が前の文で読んでいれば、取り直さずに失敗する (確かめた T の前進だけが、T を動かす)
module m23j2_retake_seen {
  import m23j2_retake_core(SNAPSHOT = 1, DROP_ON_RESTART = true, LAYS = Set(1), PRIOR = Set(2), MOVES_N = 1, WRITES_N = 1, OVERS_N = 0,
                           OTHER_SWAP = false, FLOORS_N = 2, RETAKE = 1).*
}
// 赤: 前の文で読んだ取引も、確かめずに T を取り直す。前の文で読んだ区間 2 が、取り直した T までに書かれている
module m23j2_retake_red_seen {
  import m23j2_retake_core(SNAPSHOT = 1, DROP_ON_RESTART = true, LAYS = Set(1), PRIOR = Set(2), MOVES_N = 1, WRITES_N = 1, OVERS_N = 0,
                           OTHER_SWAP = false, FLOORS_N = 2, RETAKE = 2).*
  run skewTest =
    initWith(1).then(begin)                                              // 前の文で区間 2 を T = 0 で読んでいる
        .then(write(2))                                                  // 区間 2 に時刻 1 の確定
        .then(raise(B))                                                  // B の床 2
        .then(send(A)).then(serve(A, false)).then(recv(A))             // A は moved at 1。確かめは区間 2 の確定で通らない
        .then(advEnd).expect(not(w.fresh))
        .then(send(A)).then(serve(A, false)).then(recv(A))             // fresh なしで、A が T = 0 で答える
        .then(send(B)).then(serve(B, false)).then(recv(B))             // B が床で断る。確かめずに取り直す。T = 2
        .expect(w.T == 2 and not(priorHolds))
}
// 同上の形で、移動 1 回と、範囲表の取り直し (HEAVY 用の大きい場面)
module m23j2_retake_green_wide {
  import m23j2_retake_core(SNAPSHOT = 1, DROP_ON_RESTART = true, LAYS = Set(0, 1), PRIOR = Set(), MOVES_N = 1, WRITES_N = 2, OVERS_N = 1,
                           OTHER_SWAP = true, FLOORS_N = 1, RETAKE = 1).*
}
module m23j2_retake_seen_wide {
  import m23j2_retake_core(SNAPSHOT = 1, DROP_ON_RESTART = true, LAYS = Set(0, 1), PRIOR = Set(2), MOVES_N = 1, WRITES_N = 2, OVERS_N = 1,
                           OTHER_SWAP = true, FLOORS_N = 1, RETAKE = 1).*
}
