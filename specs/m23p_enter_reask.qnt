// -*- mode: Bluespec; -*-
// M23p (1/3): 文の期限と、入口の尋ね直し (未解決の問題 37 の続き。Worker 側の残りの実装の後に残った問い)
//
// 2026-11-18 に書いた。実装より先に書いたモデルである。問いは docs/design-refresh-across-move.md の「Worker 側の残りの実装 (2026-11-18)」の
// 「モデルが要る問い」の 1、2、3、4、6 で、答えは同じ文書の「期限と入口の尋ね直し (2026-11-18)」にある。5 は M23o が答えた。
//
// M23p は、3 つのファイルからなる。検査の 1 回の起動は、ファイルの全部のモジュールを読むので、中心のモジュールごとに分けた。
//   m23p_enter_reask.qnt    m23p_enter_core  問い 6 の安全性。M23g の写しに、入口が、戻る移動のまだ届いていないグループに当たる形を足した。
//   m23p_wait_deadline.qnt  m23p_wait_core   問い 2、3、4 と、問い 6 の上限。M23m の写しに、受け取り中の子の待ちの回数 (MOVE_WAITS)、
//                                            シャードの中の尋ね直し、期限で待ちを切る形、悲観の書き込みの行ロック、autocommit の書き込み、
//                                            COMMIT の試み (2PC) を足した。
//   m23p_commit_resend.qnt  m23p_id_core     問い 1。M17 の baton の使い回しに、範囲の移動で断られた確定のやり直し (試みごとの 2PC の ID) と、
//                                            COMMIT の全体の再送 (別の Worker が、同じ baton から、試みを 0 から数え直す) を足した。
// このファイルは 1 つ目 である。
//
// 写したモデルの、足した条件を外した形 (calib) は、もとのモデルと同じ状態数になる (README の M23p の節)。

// =====================================================================================================================================
// 問い 6: 尋ねの後に、戻る移動のまだ届いていないグループに当たった入口 (M23g の写し)
//
// M23g は、移動が飛んでいる間 (pull の後、recv の前) の持ち主を 0 とし、入口は NotOwner で断って、Worker が、いまの持ち主へ送り直す
// とした。実装では、戻る移動 (D → C) の受け取り中の C は、自分のスナップショットで範囲を持つので、NotOwner ではなく、所有の確かめ
// (assertOwned の notOwned) が `group not arrived` の競合を返す。競合は取引の失敗として利用者に返る
// (test/open/ask-across-move-and-back-while-receiving.test.ts。生成器 11 の seed 83 と 163)。入口の受け取りの記録の確かめ (RECHECK) は、
// その後ろにあるので届かない。
//
// 足した条件。
//   ENTER_NA     入口が、飛んでいる移動の宛先が自分である (受け取り中で、グループがまだ届いていない) と知ったときの扱い。
//                  0  いまのコード: `group not arrived` の競合で断る。X は失敗する
//                  1  直す形: 尋ね直す (Reask)。呼び出し側は、グループの到着の待ち (arrive) からやり直し、届いた後のいまの記録で尋ねる
//                  2  赤: 尋ね直すが、到着を待たずに、いまの (古い) 記録で、すぐに尋ねる
//                  3  M23g の形: NotOwner で断る (Worker が送り直す)。写しの確かめに使う
// 到着の待ちは、グループが届くまで待つとした (xAsk は持ち主が決まるまで待つ)。実装の arrive は、同じ移動で 2 回まで引き取りを頼み、
// いまの移動の pull の答えは、グループを届かせるか (行のないグループも piece になる)、受け取りを終えさせる (M5d の ASK_AGAIN。
// m5d_green_* の noMoveRefusal と m5d_red_ask_once)。この写しは、その結果を仮定する。
// =====================================================================================================================================
module m23p_enter_core {
  // ---- 規則の条件 (M23g のもの) ----
  const RECHECK: bool
  const HELD_WINDOW: bool
  const BASE_ONLY: bool
  // ---- 足した条件 ----
  const ENTER_NA: int
  // ---- 場面 ----
  const SHAPE: int              // 0: P → C → P → C。1: P → C → D。2: P → C → D → C
  const MOVES_N: int
  const MODE: int               // 0: 読むだけの X。1: 読んで書く X (確定の検証)
  const HAS_Y: bool
  const WRITES_N: int

  pure val P = 1
  pure val C = 2
  pure val D = 3
  pure val SHARDS = Set(1, 2, 3)
  pure val MOVES = Set(1, 2, 3)
  pure val INF = 1000
  pure val FLYING = 8
  pure val APPLIED = 9
  pure val YW = 20
  pure val XW = 30
  pure val IDLE = 0
  pure val ACTIVE = 1
  pure val COMMITTED = 2
  pure val ABORTED = 3

  type Ver = { c: int, w: int }
  type Entry = { c: int, at: int, w: int, before: int }
  type Move = { m: int, arrived: bool, img: Ver, carry: bool }
  type Intent = { where: int, pts: int, c: int, pushed: int }
  type Frame = { ph: int, o: int, rid: int, asked: bool, rows: Set[Ver], changed: bool }
  type Txn = { st: int, T: int, seen: Set[int], f: Frame }
  type Ghost = {
    bad: bool, lost: bool, why: bool, unstable: bool,
    reasks: int, refusals: int, hops: int, overlaid: bool,
    na: int,                    // 足した: 入口が、届いていないグループに当たった回数
  }

  var now: int
  var mv: int -> Move
  var row: int -> Ver
  var log: int -> Set[Entry]
  var vers: Set[Ver]
  var y: Intent
  var wN: int
  var x: Txn
  var g: Ghost

  pure def max(a: int, b: int): int = if (a > b) a else b
  pure val noVer: Ver = { c: -2, w: -1 }
  pure val noMove: Move = { m: 0, arrived: false, img: noVer, carry: false }
  pure val noFrame: Frame = { ph: 0, o: 0, rid: 0, asked: false, rows: Set(), changed: false }
  pure def newest(vs: Set[Ver]): Ver = vs.fold(noVer, (acc, v) => if (v.c > acc.c) v else acc)
  pure def own(i: int): int =
    if (SHAPE == 0) (if (i == 0 or i == 2) P else C)
    else if (i == 0) P else if (i == 1) C else if (i == 2) D else C

  action init = all {
    now' = 0, mv' = MOVES.mapBy(_ => noMove),
    row' = SHARDS.mapBy(s => if (s == P) { c: 0, w: 0 } else noVer),
    log' = SHARDS.mapBy(_ => Set()), vers' = Set({ c: 0, w: 0 }),
    y' = { where: 0, pts: 0, c: 0, pushed: 0 }, wN' = 0,
    x' = { st: IDLE, T: 0, seen: Set(), f: noFrame },
    g' = { bad: false, lost: false, why: false, unstable: false, reasks: 0, refusals: 0, hops: 0, overlaid: false, na: 0 },
  }

  def n: int = MOVES.filter(i => mv.get(i).arrived).fold(0, (a, i) => max(a, i))
  def flying: bool = MOVES.exists(i => mv.get(i).m > 0 and not(mv.get(i).arrived))
  def holder: int = if (flying) 0 else own(n)
  // 足した: 飛んでいる移動の宛先 (受け取り中のシャード)。飛んでいなければ 0
  def flyTo: int = MOVES.filter(i => mv.get(i).m > 0 and not(mv.get(i).arrived)).fold(0, (a, i) => own(i))
  def m(j: int): int = if (j == 0) 0 else mv.get(j).m
  def endOf(j: int): int = if (j < 3 and mv.get(j + 1).m > 0) mv.get(j + 1).m else INF
  def inPeriod(j: int): Set[Entry] =
    if (HELD_WINDOW) log.get(own(j)).filter(e => e.at >= m(j) and e.at < endOf(j)) else log.get(own(j))
  def overlay(j: int, t: int): Set[Ver] = inPeriod(j).filter(e => e.c < m(j) and e.c <= t).map(e => { c: e.c, w: e.w })
  pure def rolled(r: Ver, es: Set[Entry], t: int): int =
    val after = es.filter(e => e.c > t)
    if (after == Set()) r.w else after.fold({ c: INF, at: 0, w: -1, before: -1 }, (acc, e) => if (e.c < acc.c) e else acc).before
  def heldRows(e: int, t: int): Set[Ver] =
    Set({ c: -1, w: rolled(mv.get(e).img, inPeriod(e - 1), t) }).union(if (BASE_ONLY) Set() else overlay(e - 1, t))
  def rows1(t: int): Set[Ver] = heldRows(1, t)
  def rows2(t: int): Set[Ver] = if (t < m(1)) rows1(t).union(overlay(1, t)) else heldRows(2, t)
  def rows3(t: int): Set[Ver] = if (t < m(2)) rows2(t).union(overlay(2, t)) else heldRows(3, t)
  def rowsFor(e: int, t: int): Set[Ver] = if (e == 1) rows1(t) else if (e == 2) rows2(t) else rows3(t)
  def hopsFor(e: int, t: int): int = if (e >= 2 and t < m(e - 1)) (if (e == 3 and t < m(1)) 3 else 2) else 1
  def chg(s: int, lo: int, hi: int): bool = log.get(s).exists(e => e.w != XW and e.c > lo and e.c <= hi)
  def chain1(lo: int): bool = chg(own(0), lo, m(1))
  def chain2(lo: int): bool = chg(own(1), lo, m(2)) or (lo < m(1) and chain1(lo))
  def chain3(lo: int): bool = chg(own(2), lo, m(3)) or (lo < m(2) and chain2(lo))
  def chainFor(e: int, lo: int): bool = if (e == 1) chain1(lo) else if (e == 2) chain2(lo) else chain3(lo)

  def truth(t: int): int = newest(vers.filter(v => v.c <= t)).w
  def yOpen: bool = y.where >= 1 and y.where <= 3
  def yAt(s: int): bool = y.where == s

  // ---- 書き手 (M23g のまま) ----
  action wWrite = all {
    wN < WRITES_N, holder != 0, not(yAt(holder)),
    val h = holder
    val c = now + 1
    val v = { c: c, w: 11 + wN }
    all {
      now' = c, wN' = wN + 1,
      log' = log.setBy(h, es => es.union(Set({ c: c, at: c, w: v.w, before: row.get(h).w }))),
      row' = row.set(h, v), vers' = vers.union(Set(v)),
      mv' = mv, y' = y, x' = x, g' = g,
    }
  }
  action yPrepare = all {
    HAS_Y, y.where == 0, holder != 0,
    now' = now + 1, y' = { where: holder, pts: now + 1, c: 0, pushed: 0 },
    mv' = mv, row' = row, log' = log, vers' = vers, wN' = wN, x' = x, g' = g,
  }
  action yDecide(c: int): bool = all {
    y.where != 0, y.where != APPLIED, y.c == 0, c >= y.pts, c > y.pushed, c <= now,
    y' = y.with("c", c), vers' = vers.union(Set({ c: c, w: YW })),
    now' = now, mv' = mv, row' = row, log' = log, wN' = wN, x' = x, g' = g,
  }
  action yPhase2 = all {
    yOpen, y.c > 0,
    val s = y.where
    all {
      log' = log.setBy(s, es => es.union(Set({ c: y.c, at: now, w: YW, before: row.get(s).w }))),
      row' = row.set(s, { c: y.c, w: YW }),
      y' = y.with("where", APPLIED),
      now' = now, mv' = mv, vers' = vers, wN' = wN, x' = x, g' = g,
    }
  }

  // ---- 移動 (M23g のまま) ----
  action pull(i: int): bool = all {
    i <= MOVES_N, i == n + 1, not(flying), mv.get(i).m == 0,
    val s = own(i - 1)
    all {
      now' = now + 1,
      mv' = mv.set(i, { m: now + 1, arrived: false, img: row.get(s), carry: yAt(s) }),
      row' = row.set(s, noVer),
      y' = if (yAt(s)) y.with("where", FLYING) else y,
      log' = log, vers' = vers, wN' = wN, x' = x, g' = g,
    }
  }
  action recv(i: int): bool = all {
    mv.get(i).m > 0, not(mv.get(i).arrived),
    mv' = mv.set(i, mv.get(i).with("arrived", true)),
    row' = row.set(own(i), mv.get(i).img),
    y' = if (y.where == FLYING) y.with("where", own(i)) else y,
    now' = now, log' = log, vers' = vers, wN' = wN, x' = x, g' = g,
  }

  // ---- 取引 X ----
  action xBegin = all {
    x.st == IDLE,
    if (MODE == 0) all {
      x' = { st: ACTIVE, T: now, seen: Set(), f: noFrame }, y' = y,
    } else all {
      holder != 0, not(yAt(holder) and y.c > 0),
      x' = { st: ACTIVE, T: now, seen: Set(row.get(holder).w), f: noFrame },
      y' = if (yAt(holder)) y.with("pushed", max(y.pushed, now)) else y,
    },
    now' = now, mv' = mv, row' = row, log' = log, vers' = vers, wN' = wN, g' = g,
  }
  def frameFor(o: int, rid: int): Frame =
    val asked = rid >= 1 and x.T < m(rid)
    { ph: if (asked) 1 else 2, o: o, rid: rid, asked: asked, rows: Set(), changed: false }
  // 持ち主が決まる (グループが届く) まで待ってから尋ねる
  action xAsk = all {
    x.st == ACTIVE, x.f.ph == 0, holder != 0, MODE == 1 or x.seen == Set(),
    x' = x.with("f", frameFor(holder, n)),
    now' = now, mv' = mv, row' = row, log' = log, vers' = vers, y' = y, wN' = wN, g' = g,
  }
  action xAnswer = all {
    x.f.ph == 1,
    x' = x.with("f", { ...x.f, ph: 2, rows: if (MODE == 0) rowsFor(x.f.rid, x.T) else Set(), changed: MODE == 1 and chainFor(x.f.rid, x.T) }),
    now' = now, mv' = mv, row' = row, log' = log, vers' = vers, y' = y, wN' = wN, g' = g,
  }
  action xEnter = all {
    x.st == ACTIVE, x.f.ph == 2,
    val o = x.f.o
    val f = x.f
    // 足した: 入口の所有の確かめが、受け取り中の、まだ届いていないグループに当たった (戻る移動の宛先が自分)
    val notArrived = flying and flyTo == o
    if (holder != o and notArrived and ENTER_NA == 0) all {
      // いまのコード: `group not arrived` の競合。X は失敗する (読んだ行を誰も書いていなくても)
      x' = { ...x, st: ABORTED, f: noFrame }, g' = g.with("na", g.na + 1),
      now' = now, mv' = mv, row' = row, log' = log, vers' = vers, y' = y, wN' = wN,
    } else if (holder != o and notArrived and ENTER_NA == 1) all {
      // 直す形: 尋ね直す。到着の待ちから (xAsk は、持ち主が決まるまで待つ)
      x' = x.with("f", noFrame), g' = { ...g, reasks: g.reasks + 1, na: g.na + 1 },
      now' = now, mv' = mv, row' = row, log' = log, vers' = vers, y' = y, wN' = wN,
    } else if (holder != o and notArrived and ENTER_NA == 2) all {
      // 赤: 到着を待たずに、いまの記録 (飛んでいる移動の前のもの) で尋ね直す
      x' = x.with("f", frameFor(o, n)), g' = { ...g, reasks: g.reasks + 1, na: g.na + 1 },
      now' = now, mv' = mv, row' = row, log' = log, vers' = vers, y' = y, wN' = wN,
    } else if (holder != o) all {
      // 持ち主でなくなった (ENTER_NA = 3 では、届いていないグループも、M23g と同じく、ここ)。NotOwner で断り、Worker が送り直す
      x' = x.with("f", noFrame), g' = g.with("refusals", g.refusals + 1),
      now' = now, mv' = mv, row' = row, log' = log, vers' = vers, y' = y, wN' = wN,
    } else if (RECHECK and n != f.rid) all {
      x' = x.with("f", frameFor(o, n)), g' = g.with("reasks", g.reasks + 1),
      now' = now, mv' = mv, row' = row, log' = log, vers' = vers, y' = y, wN' = wN,
    } else if (MODE == 0) all {
      not(yAt(o) and y.c > 0 and y.c <= x.T),
      val all0 = f.rows.union(overlay(n, x.T))
      val v = if (f.asked) newest(all0).w else rolled(row.get(o), inPeriod(n), x.T)
      all {
        x' = { ...x, st: COMMITTED, seen: Set(v), f: noFrame },
        y' = if (yAt(o) and y.c == 0 and y.pts <= x.T) y.with("pushed", max(y.pushed, x.T)) else y,
        g' = { ...g, bad: g.bad or v != truth(x.T),
               unstable: g.unstable or (f.asked and n == f.rid and f.rows != rowsFor(f.rid, x.T)),
               hops: if (f.asked) max(g.hops, hopsFor(f.rid, x.T)) else g.hops,
               overlaid: g.overlaid or (f.asked and g.reasks > 0 and f.rows.exists(r => r.c >= 0 and r.w == v)) },
        now' = now, mv' = mv, row' = row, log' = log, vers' = vers, wN' = wN,
      }
    } else all {
      val changed = chg(o, x.T, INF) or (f.asked and f.changed)
      val ok = not(changed) and not(yAt(o))
      val c = now + 1
      all {
        x' = { ...x, st: if (ok) COMMITTED else ABORTED, f: noFrame },
        now' = if (ok) c else now,
        log' = if (ok) log.setBy(o, es => es.union(Set({ c: c, at: c, w: XW, before: row.get(o).w }))) else log,
        row' = if (ok) row.set(o, { c: c, w: XW }) else row,
        vers' = if (ok) vers.union(Set({ c: c, w: XW })) else vers,
        g' = { ...g, lost: g.lost or (ok and vers.exists(v => v.c > x.T)),
               why: g.why or (not(ok) and (vers.exists(v => v.c > x.T) or yOpen)) },
        mv' = mv, y' = y, wN' = wN,
      }
    }
  }

  action xStep = any { xBegin, xAsk, xAnswer, xEnter }
  action step = any {
    xStep, wWrite, yPrepare, yPhase2,
    { nondet c = oneOf(1.to(8)) yDecide(c) },
    { nondet i = oneOf(MOVES) any { pull(i), recv(i) } },
  }

  // ---- 不変条件 (M23g のまま) ----
  val readConsistent = not(g.bad)
  val serializable = not(g.lost)
  val placementIndependent = x.st != ABORTED or g.why
  val answerStable = not(g.unstable)
  val boundedReasks = g.reasks <= MOVES_N
  val boundedRefusals = g.refusals <= MOVES_N
  val m23gSafe = and { readConsistent, serializable, placementIndependent, answerStable, boundedReasks, boundedRefusals }

  // ---- witness ----
  val witnessReasked = not(x.st == COMMITTED and g.reasks > 0)
  // 足した: 入口が、届いていないグループに当たって尋ね直し、X が終わった (読みは答え、確かめは確定した)
  val witnessNotArrivedDone = not(x.st == COMMITTED and g.na > 0)
  // 足した: 同上、尋ね直した確かめが、ほかの期間の確定を見つけて、X が競合で失敗した
  val witnessNotArrivedConflict = not(x.st == ABORTED and g.na > 0 and g.why)

  // ---- 活性 ----
  val vars = (now, mv, row, log, vers, y, wN, x, g)
  temporal fairness = and {
    weakFair(xStep, vars), weakFair(yPhase2, vars),
    weakFair(recv(1), vars), weakFair(recv(2), vars), weakFair(recv(3), vars),
  }
  temporal xEnds = fairness implies eventually(x.st == COMMITTED or x.st == ABORTED)
}

// ---- 問い 6 の緑: 入口は、尋ねた後の要求が届いていないグループに当たったら、到着の待ちから尋ね直す -------------------------------

// 読むだけの X。P → C → P → C (戻る移動の受け取り中に、答えが返る)
module m23p_enter_green_read {
  import m23p_enter_core(RECHECK = true, HELD_WINDOW = true, BASE_ONLY = true, ENTER_NA = 1, SHAPE = 0, MOVES_N = 3, MODE = 0,
                         HAS_Y = true, WRITES_N = 2).*
  // C が P に尋ねている間に、範囲が P へ戻り、また C へ動き始める。答えが返ると、C は受け取り中で、グループはまだ届いていない。
  // 入口が尋ね直させ、グループが届いた後の記録 (3) で尋ね直して、T の値で答える
  run notArrivedTest =
    init.then(yPrepare)                                                  // pts 1
        .then(xBegin)                                                    // T = 1
        .then(pull(1)).then(recv(1))                                     // m1 = 2。intent は C へ
        .then(xAsk).then(xAnswer)                                        // C は P に尋ねる (記録 1)
        .then(pull(2)).then(recv(2))                                     // 範囲は P へ戻る
        .then(yDecide(1)).then(yPhase2)                                  // Y は P の 2 度目の期間に c = 1 で適用される
        .then(pull(3))                                                   // また C へ。C は受け取り中
        .then(xEnter)                                                    // 届いていない。尋ね直す (いまのコードは group not arrived)
        .expect(x.st == ACTIVE and x.f.ph == 0 and g.na == 1 and g.reasks == 1)
        .then(recv(3)).then(xAsk).then(xAnswer).then(xEnter)
        .expect(x.st == COMMITTED and x.seen == Set(YW) and m23gSafe)
}
// 読んで書く X (確定の検証)
module m23p_enter_green_validate {
  import m23p_enter_core(RECHECK = true, HELD_WINDOW = true, BASE_ONLY = true, ENTER_NA = 1, SHAPE = 0, MOVES_N = 3, MODE = 1,
                         HAS_Y = true, WRITES_N = 2).*
}
// 範囲が別のシャードを回って戻る形 (P → C → D → C)。生成器 11 の seed 83 と 163 の形 (s0 → s2 → s0 → s2 は SHAPE 0 と同じ)
module m23p_enter_green_read_d {
  import m23p_enter_core(RECHECK = true, HELD_WINDOW = true, BASE_ONLY = true, ENTER_NA = 1, SHAPE = 2, MOVES_N = 3, MODE = 0,
                         HAS_Y = true, WRITES_N = 2).*
}
module m23p_enter_green_validate_d {
  import m23p_enter_core(RECHECK = true, HELD_WINDOW = true, BASE_ONLY = true, ENTER_NA = 1, SHAPE = 2, MOVES_N = 3, MODE = 1,
                         HAS_Y = true, WRITES_N = 2).*
}
// 活性 (m23g_live と同じ場面)
module m23p_enter_live {
  import m23p_enter_core(RECHECK = true, HELD_WINDOW = true, BASE_ONLY = true, ENTER_NA = 1, SHAPE = 0, MOVES_N = 3, MODE = 0,
                         HAS_Y = true, WRITES_N = 0).*
}
// 写しの確かめ: 届いていないグループを、M23g と同じく NotOwner で断る形。m23g_green_read と同じ状態数になる
module m23p_enter_calib {
  import m23p_enter_core(RECHECK = true, HELD_WINDOW = true, BASE_ONLY = true, ENTER_NA = 3, SHAPE = 0, MOVES_N = 3, MODE = 0,
                         HAS_Y = true, WRITES_N = 2).*
}

// ---- 問い 6 の赤 ------------------------------------------------------------------------------------------------------------------

// 赤: いまのコード。読むだけの X が、誰も書いていない行の読みで、group not arrived の競合で失敗する
module m23p_enter_today_read {
  import m23p_enter_core(RECHECK = true, HELD_WINDOW = true, BASE_ONLY = true, ENTER_NA = 0, SHAPE = 0, MOVES_N = 3, MODE = 0,
                         HAS_Y = false, WRITES_N = 0).*
  run groupNotArrivedTest =
    init.then(xBegin)
        .then(pull(1)).then(recv(1))
        .then(xAsk).then(xAnswer)                                        // C は P に尋ねる
        .then(pull(2)).then(recv(2)).then(pull(3))                       // P へ戻り、また C へ動き始める
        .then(xEnter)
        .expect(x.st == ABORTED and not(placementIndependent))
}
// 赤: いまのコード、確定の検証。P → C → D → C (書き手のない場面で、確定が失敗する)
module m23p_enter_today_validate_d {
  import m23p_enter_core(RECHECK = true, HELD_WINDOW = true, BASE_ONLY = true, ENTER_NA = 0, SHAPE = 2, MOVES_N = 3, MODE = 1,
                         HAS_Y = false, WRITES_N = 0).*
}
// 赤: 尋ね直すが、到着を待たずに、すぐに尋ねる。戻る移動の受け取りが続く間、尋ね直しが限りなく続く (移動の数で抑えられない)
module m23p_enter_red_reask_at_once {
  import m23p_enter_core(RECHECK = true, HELD_WINDOW = true, BASE_ONLY = true, ENTER_NA = 2, SHAPE = 0, MOVES_N = 3, MODE = 0,
                         HAS_Y = false, WRITES_N = 0).*
}
