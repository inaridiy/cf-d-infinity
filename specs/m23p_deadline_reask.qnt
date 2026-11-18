// -*- mode: Bluespec; -*-
// M23p: 文の期限と、入口の尋ね直し (未解決の問題 37 の続き。Worker 側の残りの実装の後に残った問い)
//
// 2026-11-18 に書いた。実装より先に書いたモデルである。問いは docs/design-refresh-across-move.md の「Worker 側の残りの実装 (2026-11-18)」の
// 「モデルが要る問い」の 1、2、3、4、6 で、答えは同じ文書の「期限と入口の尋ね直し (2026-11-18)」にある。5 は M23o が答えた。
//
// このファイルは、3 つの中心のモジュールと、そのインスタンスからなる。
//   m23p_enter_core  問い 6 の安全性。M23g の写しに、入口が、戻る移動のまだ届いていないグループに当たる形を足した。
//   m23p_wait_core   問い 2、3、4 と、問い 6 の上限。M23m の写しに、受け取り中の子の待ちの回数 (MOVE_WAITS)、シャードの中の尋ね直し、
//                    期限で待ちを切る形、悲観の書き込みの行ロック、autocommit の書き込み、COMMIT の試み (2PC) を足した。
//   m23p_id_core     問い 1。M17 の baton の使い回しに、範囲の移動で断られた確定のやり直し (試みごとの 2PC の ID) と、COMMIT の全体の
//                    再送 (別の Worker が、同じ baton から、試みを 0 から数え直す) を足した。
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

// =====================================================================================================================================
// 問い 2、3、4 と、問い 6 の上限: 文の期限と、シャードの中の待ち (M23m の写し)
//
// M23m の期限は、応答を待つ間と、受け取り中の子に待たされる間にも掛かり、期限の後に届いた答えは使わない (expire)。実装は、断りの後に
// やり直すかを決めるところ (Txn.retryMove、Txn.retryCommit、Db.attemptStatement) でだけ期限を見る。シャードの中の待ち (受け取り中の
// 子の waitForReceive は MOVE_WAITS 回まで、入口の尋ね直しは REASKS 回まで) の間、Worker は答えを待ち続ける。
//
// 足した条件 (どれも、M23m の形の値では、M23m と同じ振る舞いになる)。
//   KIND       文の種類。0 取引の全表の読み (M23m の文)。1 悲観の取引の書き込み (答えるときに、シャードが行ロックを取り、Worker は答えの
//              書き込みを溜める)。2 autocommit の 1 シャードの書き込み (答えるときに、シャードが適用する)。3 取引の COMMIT (2PC の試み。下)。
//              4 複数のシャードに書く autocommit の文 (中の取引の文と、中の確定。外の文の期限を分け合う)
//   CUT        期限で、何を切るか。0 実装: 期限は、断りの後にやり直すかを決めるところでだけ見る。1 M23m の形: Worker が、期限に、
//              待っている要求を捨てて SQLITE_BUSY で終える (捨てた要求は、シャードでは続く)。2 シャードの期限: 要求が期限 (残りの時間) を
//              運び、シャードは、期限が来たら、待ち (受け取り中の子の待ちと、前の持ち主への尋ね) を終えて、移動による断り (migrating) で
//              答える。Worker は、どの要求の答えも待つ
//   MW         受け取り中の子が、1 つの要求を待たせる回数 (MOVE_WAITS)。超えたら migrating で断る。-1 は上限なし
//   ASKS       シャードは、前の持ち主に尋ねてから、入口に入る (不変条件 B と D)。尋ねている間に範囲が出て行って戻ると、入口が尋ね直させる
//   NA         入口が、受け取り中の届いていないグループに当たった。0 いまのコード (group not arrived の競合)。1 到着の待ちから尋ね直す。
//              2 待たずに、すぐに尋ね直す (anchor の driveStep と、DROP の前の確かめ unchangedStep の Reask の道の形)
//   RX         1 つの要求が尋ね直す回数 (REASKS)。-1 は上限なし。OVER は、超えたときの答え: 0 いまのコード (競合)、1 migrating
//   LATE       赤: Worker が、捨てた要求の遅れた答えを使う (悲観の書き込みの答えを溜める)
//   REG_SEND   Worker は、ロックを取る要求を送る前に、そのシャードを unlock の宛先に数える。false はいまのコード (Txn.dml は、答えで数える)
//   OWN、NEWID COMMIT の試みの、M24d の OWN_ABORTED と NEW_ID
//   SHARED     KIND 4: 中の確定は、外の文の期限を分け合う。false は、中の確定が、自分の期限 (始めてから B 刻み) を持つ
//   COUNTED    KIND 4 の赤: 範囲の移動による断りを、外の文の競合のやり直しの回数 (retries。モデルでは CONF) に数える
//
// COMMIT の試み (KIND 3 と、KIND 4 の中の確定)。参加者は、動く範囲の持ち主 (要求の宛先で、anchor) と、動かないシャード P である。
// anchor は、自分の待ちと尋ねを済ませてから、P に prepare を送り、P の答えの後で、自分の入口に入る (kernel.ts の driveStep)。
// anchor が範囲の移動で断れば、中止を記録して Worker に答え、P の intent を消す abort は後から届く (abortLand)。やり直しの試みの
// prepare が、P で、その intent に当たる。OWN なら数えずに消し、そうでなければ intent on の競合で断る。NEWID でなければ、やり直しは
// 同じ ID になり、anchor は、記録した中止を答える (conflict: aborted)。
//
// 時刻、移動、網は M23m と同じである。MAXT は場面の定数にした。取引は、文の後に終わる (txnEnd: 取引の unlock は、Worker が数えた
// シャードにだけ届く)。
//
// invariant (M23m の noRouteFailure、busyOnlyAtDeadline、busyNeedsMove に足したもの)
//   noRouteFailure     M23m のもの。ほかの接続は書かないので、競合 (CONFLICT) も、範囲の移動だけが起こしたものである。それも数える
//   busyNoEffect       SQLITE_BUSY で終わった文は、何も効かせていない (溜めた書き込みも、適用した autocommit の書き込みも、確定した試みもない)。
//                      SQLite の SQLITE_BUSY と同じである
//   noOrphanLock       取引が終わった後に、取引の行ロックが残らない (lease の期限を待たずに)
//   retriesInDeadline  Worker は、文の期限 (外の文のもの) が来た後に、やり直しを決めない
//   endsByDeadline     文は、期限の刻みを越えて続かない (網が要求を遅らせない場面で)
// temporal
//   stmtEnds           文は、いつか答えるか、失敗する
// =====================================================================================================================================
module m23p_wait_core {
  const KIND: int
  const CUT: int
  const MW: int
  const ASKS: bool
  const NA: int
  const RX: int
  const OVER: int
  const LATE: bool
  const REG_SEND: bool
  const OWN: bool
  const NEWID: bool
  const SHARED: bool
  const COUNTED: bool
  const CONF: int
  // ---- M23m の場面 ----
  const WAIT_CHILD: bool
  const MOVE_RATE: bool
  const K: int
  const DELAY: bool
  const PULL_TICKS: int
  const MAXT: int
  const MAXMOVES: int           // 文の間に始まる移動の数の上限。-1 は上限なし (数えない)

  pure val A = 1
  pure val B = 2                // 期限 (5 秒) を、刻みの数で
  // 文
  pure val RUNNING = 0
  pure val DONE = 1
  pure val BUSY = 2
  pure val NOTOWNER = 3
  pure val MIGRATING = 4
  pure val CONFLICT = 5
  // 要求
  pure val R_NONE = 0
  pure val R_FLIGHT = 1
  pure val R_WAIT = 2
  pure val R_REFUSED_NEW = 3
  pure val R_REFUSED_SAME = 4
  pure val R_SLEEP = 5
  pure val R_ASK = 6            // 足した: シャードが前の持ち主に尋ね、答えを待っている

  // シャードの中の要求の進みと、期限
  type Sh = { waits: int, reasks: int, back: bool, phase: int, dl: int, orph: bool, orphDest: int }
  // 文の効き目と、取引の終わり
  type Fx = { lockAt: int, reg: Set[int], buffered: bool, applied: bool, committed: bool, ended: bool }
  // COMMIT の試み。pOk: P がこの試みを prepare した。oldI: P に残る、中止した試みの intent (0 なし、1 同じ取引、2 前の取引)。
  // sameId: いまの試みの ID は、中止を記録した ID である。conf: 外の文の競合のやり直しの回数
  type Cm = { pOk: bool, oldI: int, sameId: bool, conf: int, metOld: bool }
  // nmov: 始まった移動の数 (MAXMOVES を置く場面だけで数える)
  type Gh = { lateRetry: bool, pastDl: bool, didReask: bool, nmov: int }

  var now: int
  var owner: int
  var moving: bool
  var moveAt: int
  var movesNow: int
  var snap: int
  var req: int
  var dest: int
  var st: int
  var refusedAt: Set[int]
  var nref: int
  var moved: bool
  var lateNet: bool
  var sh: Sh
  var fx: Fx
  var cm: Cm
  var gh: Gh

  pure val CONFL = 9            // 答えの種類: 競合
  pure def other(s: int): int = 3 - s
  pure def min(a: int, b: int): int = if (a < b) a else b
  def canEnd: bool = moving and now >= moveAt + PULL_TICKS
  def commitNow: bool = KIND == 3 or (KIND == 4 and sh.phase == 1)
  def effectful: bool = KIND == 1 or KIND == 2 or commitNow
  // シャードの期限 (CUT = 2): 期限が来たら、シャードの中の待ちと尋ねを終える
  def timerCut: bool = CUT == 2 and st == RUNNING and now >= sh.dl and (req == R_WAIT or req == R_ASK)
  def urgent: bool = or {
    st == RUNNING and (req == R_NONE or req == R_REFUSED_NEW or req == R_REFUSED_SAME),
    st == RUNNING and req == R_FLIGHT and not(DELAY),
    canEnd,
    timerCut,
  }
  // P の prepare。COMMIT の試みの anchor が、自分の待ちと尋ねを済ませて、P に prepare を送ったとき
  def pConflict: bool = commitNow and not(cm.pOk) and (cm.oldI == 2 or (cm.oldI == 1 and not(OWN)))
  def pAfter: Cm =
    if (commitNow and not(cm.pOk)) { ...cm, pOk: true, oldI: if (cm.oldI == 1) 0 else cm.oldI, metOld: cm.metOld or cm.oldI == 1 }
    else cm
  action keepMove = all { owner' = owner, moving' = moving, moveAt' = moveAt, movesNow' = movesNow }
  action keepGhost = all { refusedAt' = refusedAt, nref' = nref, moved' = moved, lateNet' = lateNet }

  action init = all {
    now' = 0, owner' = A, moving' = false, moveAt' = 0, movesNow' = 0, snap' = A, req' = R_NONE, dest' = A, st' = RUNNING,
    refusedAt' = Set(), nref' = 0, moved' = false, lateNet' = false,
    sh' = { waits: 0, reasks: 0, back: false, phase: 0, dl: B, orph: false, orphDest: 0 },
    fx' = { lockAt: 0, reg: Set(), buffered: false, applied: false, committed: false, ended: false },
    cm' = { pOk: false, oldI: 0, sameId: false, conf: 0, metOld: false },
    gh' = { lateRetry: false, pastDl: false, didReask: false, nmov: 0 },
  }

  // ---- 範囲の移動 (M23m のまま。尋ねている要求には、範囲が動いたことを覚える) ----
  action moveStart = all {
    not(moving), not(MOVE_RATE) or movesNow < K, MAXMOVES < 0 or gh.nmov < MAXMOVES,
    owner' = other(owner), moving' = true, moveAt' = now, movesNow' = if (MOVE_RATE) movesNow + 1 else movesNow,
    now' = now, snap' = snap, req' = req, dest' = dest, st' = st,
    refusedAt' = refusedAt, nref' = nref, moved' = (moved or st == RUNNING), lateNet' = lateNet,
    sh' = if (req == R_ASK) sh.with("back", true) else sh, fx' = fx, cm' = cm,
    gh' = if (MAXMOVES >= 0) gh.with("nmov", gh.nmov + 1) else gh,
  }
  action moveEnd = all {
    canEnd,
    moving' = false, req' = if (req == R_WAIT) R_FLIGHT else req,
    now' = now, owner' = owner, moveAt' = 0, movesNow' = movesNow, snap' = snap, dest' = dest, st' = st,
    keepGhost, sh' = sh, fx' = fx, cm' = cm, gh' = gh,
  }
  action tick = all {
    not(urgent),
    now' = if (now < MAXT) now + 1 else now, movesNow' = 0,
    moveAt' = if (now < MAXT or not(moving)) moveAt else moveAt - PULL_TICKS,
    req' = if (req == R_SLEEP) R_NONE else req,
    owner' = owner, moving' = moving, snap' = snap, dest' = dest, st' = st,
    refusedAt' = refusedAt, nref' = nref, moved' = moved, lateNet' = (lateNet or (st == RUNNING and req == R_FLIGHT)),
    sh' = sh, fx' = fx, cm' = cm,
    // 期限の刻みを越えて続いた (M23m の形 CUT = 1 では数えない。写しの状態数を変えないため)
    gh' = gh.with("pastDl", gh.pastDl or (CUT != 1 and st == RUNNING and now >= B)),
  }

  // ---- 要求の結果 ----
  // 競合。COMMIT の試みで P にこの試みの intent があれば、abort は後から届く。KIND 4 は、外の文が新しい取引でやり直す (CONF 回まで)
  action conflictOut(c2: Cm, s2: Sh): bool = all {
    val pending = if (commitNow and c2.pOk) 1 else c2.oldI
    if (KIND == 4 and c2.conf < CONF) all {
      st' = st, req' = R_NONE, snap' = owner,
      cm' = { pOk: false, oldI: if (pending != 0) 2 else 0, sameId: false, conf: c2.conf + 1, metOld: c2.metOld },
      sh' = s2.with("phase", 0),
    } else all {
      st' = CONFLICT, req' = R_NONE, snap' = snap, cm' = { ...c2, pOk: false, oldI: pending }, sh' = s2,
    },
    now' = now, keepMove, dest' = dest, keepGhost, fx' = fx, gh' = gh,
  }
  // 答えた。KIND 4 の中の文なら、中の確定へ進む
  action servedOut(c2: Cm, s2: Sh): bool = all {
    if (KIND == 4 and s2.phase == 0) all {
      st' = st, req' = R_NONE, fx' = fx, cm' = c2,
      sh' = { ...s2, phase: 1, dl: if (SHARED) s2.dl else min(now + B, MAXT) },
    } else all {
      st' = DONE, req' = R_NONE, sh' = s2,
      fx' = if (KIND == 1) { ...fx, lockAt: dest, buffered: true, reg: fx.reg.union(Set(dest)) }
            else if (KIND == 2) fx.with("applied", true)
            else if (commitNow) fx.with("committed", true)
            else fx,
      cm' = c2.with("pOk", false),
    },
    now' = now, keepMove, snap' = snap, dest' = dest, keepGhost, gh' = gh,
  }
  // 待つ、尋ねる、断る、答える。範囲の移動による断りは、COMMIT の試みなら、anchor が中止を記録する (P の intent の abort は後から)
  action outcome(r: int, c2: Cm, s2: Sh): bool = all {
    val isRefusal = r == R_REFUSED_NEW or r == R_REFUSED_SAME
    val c3 = if (commitNow and isRefusal) { ...c2, pOk: false, oldI: if (c2.pOk) 1 else c2.oldI } else c2
    if (r == R_NONE) servedOut(c2, s2)
    else all {
      req' = r, st' = st,
      refusedAt' = if (isRefusal) refusedAt.union(Set(now)) else refusedAt,
      nref' = if (isRefusal and nref < 3) nref + 1 else nref, moved' = moved, lateNet' = lateNet,
      now' = now, keepMove, snap' = snap, dest' = dest, sh' = s2, fx' = fx, cm' = c3, gh' = gh,
    }
  }

  // ---- Worker ----
  action send = all {
    st == RUNNING, req == R_NONE,
    req' = R_FLIGHT, dest' = snap,
    now' = now, keepMove, snap' = snap, st' = st, keepGhost,
    sh' = { ...sh, waits: 0, reasks: 0, back: false },
    fx' = if (REG_SEND and KIND == 1) fx.with("reg", fx.reg.union(Set(snap))) else fx,
    cm' = cm, gh' = gh,
  }
  // 断りを扱う (M23m の POLICY = 1、PROGRESS)。期限は、外の文のもの (KIND 4 で SHARED でなければ、中の確定のもの)
  action onRefusal = all {
    st == RUNNING, req == R_REFUSED_NEW or req == R_REFUSED_SAME,
    val isNew = req == R_REFUSED_NEW
    if (COUNTED and cm.conf >= CONF) all {
      // 赤: 移動による断りを、外の文の競合のやり直しの回数に数えた。数え切ると、断りが利用者に返る
      st' = if (isNew) NOTOWNER else MIGRATING, req' = R_NONE, snap' = snap, sh' = sh, cm' = cm, gh' = gh,
    } else if (now >= sh.dl) all {
      st' = BUSY, req' = R_NONE, snap' = snap, sh' = sh, cm' = cm, gh' = gh,
    } else all {
      st' = st, snap' = owner, req' = if (not(isNew)) R_SLEEP else R_NONE,
      // やり直しの試み。COUNTED なら、外の文が新しい取引でやり直す (前の取引の intent は、ほかの取引のもの)
      sh' = if (COUNTED) sh.with("phase", 0) else sh,
      cm' = if (COUNTED) { pOk: false, oldI: if (cm.oldI != 0) 2 else 0, sameId: false, conf: cm.conf + 1, metOld: cm.metOld }
            // 新しい範囲表のない断り (migrating) の後は、参加者も範囲も同じなので、NEW_ID がなければ同じ ID になる
            else cm.with("sameId", commitNow and not(NEWID) and not(isNew)),
      gh' = gh.with("lateRetry", gh.lateRetry or now >= B),
    },
    now' = now, keepMove, dest' = dest, fx' = fx, keepGhost,
  }
  // M23m の形 (CUT = 1): Worker が、期限に、待っている要求を捨てる。効き目のある要求は、シャードでは続く (orph)
  action expire = all {
    CUT == 1, st == RUNNING, req == R_SLEEP or req == R_FLIGHT or req == R_WAIT or req == R_ASK, now >= sh.dl,
    st' = BUSY, req' = R_NONE,
    sh' = if (effectful and req != R_SLEEP) { ...sh, orph: true, orphDest: dest } else sh,
    now' = now, keepMove, snap' = snap, dest' = dest, keepGhost, fx' = fx, cm' = cm, gh' = gh,
  }

  // ---- シャード ----
  action deliver = all {
    st == RUNNING, req == R_FLIGHT,
    val canWait = (MW < 0 or sh.waits < MW) and not(CUT == 2 and now >= sh.dl)
    // 前の持ち主に尋ねるのは、文の間に範囲が動いて、文の時刻が、いまの持ち主が受け持ち始める前のときである (移動がなければ尋ねない)
    val kind = if (dest != owner) R_REFUSED_NEW else if (moving and WAIT_CHILD and canWait) R_WAIT
               else if (moving) R_REFUSED_SAME else if (ASKS and moved) R_ASK else R_NONE
    val s2 = if (kind == R_WAIT and MW >= 0) sh.with("waits", sh.waits + 1) else if (kind == R_ASK) sh.with("back", false) else sh
    if (commitNow and cm.sameId) conflictOut(cm, sh)                     // anchor は、記録した中止を答える (conflict: aborted)
    else if (kind == R_WAIT or kind == R_ASK) outcome(kind, cm, s2)     // anchor は、P に prepare を送る前に待つか尋ねる
    else if (pConflict) conflictOut(cm, s2)                              // P が、中止した試みの intent で断る (intent on)
    else outcome(kind, pAfter, s2)
  }
  // 前の持ち主の答えが届き、入口に入る。COMMIT の試みの anchor は、その前に P に prepare を送る
  action answer = all {
    st == RUNNING, req == R_ASK,
    val na = moving and dest == owner                  // 受け取り中で、グループがまだ届いていない
    val stale = not(moving) and dest == owner and sh.back   // 範囲が出て行って戻り、受け取り終えた (受け取りの記録が替わった)
    val over = RX >= 0 and sh.reasks >= RX
    val again = na or stale
    val c1 = pAfter
    if (pConflict) conflictOut(cm, sh)
    else if (dest != owner) outcome(R_REFUSED_NEW, c1, sh)
    else if (na and NA == 0) conflictOut(c1, sh)                         // いまのコード: group not arrived
    else if (again and over and OVER == 0) conflictOut(c1, sh)           // いまのコード: REASKS を超えた競合
    else if (again and (over or (CUT == 2 and now >= sh.dl))) outcome(R_REFUSED_SAME, c1, sh)
    else if (again) all {
      // 尋ね直す。NA = 1 と RECHECK は、到着の待ちから (受け取り中なら、子の待ちに入る)。NA = 2 は、待たずにすぐ尋ねる
      req' = if (na and NA == 2) R_ASK else R_FLIGHT, st' = st,
      sh' = { ...sh, reasks: if (RX >= 0) sh.reasks + 1 else sh.reasks, back: false },
      cm' = c1, gh' = gh.with("didReask", true),
      now' = now, keepMove, snap' = snap, dest' = dest, keepGhost, fx' = fx,
    }
    else outcome(R_NONE, c1, sh)
  }
  // シャードの期限 (CUT = 2)。待ちと尋ねを終えて、migrating で答える
  action shardExpire = all { timerCut, outcome(R_REFUSED_SAME, cm, sh) }
  // 捨てた要求 (CUT = 1) を、シャードが後で処理する。持ち主のままなら、答える (ロックを取る、適用する、確定する)
  action orphanServe = all {
    sh.orph,
    val ok = sh.orphDest == owner and not(moving)
    all {
      fx' = if (not(ok)) fx
            else if (KIND == 1) { ...fx, lockAt: sh.orphDest, buffered: fx.buffered or LATE, reg: if (LATE) fx.reg.union(Set(sh.orphDest)) else fx.reg }
            else if (KIND == 2) fx.with("applied", true)
            else if (commitNow) fx.with("committed", true)
            else fx,
      sh' = sh.with("orph", false),
      now' = now, keepMove, snap' = snap, req' = req, dest' = dest, st' = st, keepGhost, cm' = cm, gh' = gh,
    }
  }
  // 取引が終わる (悲観の取引)。unlock は、Worker が数えたシャードにだけ届く
  action txnEnd = all {
    KIND == 1, st != RUNNING, not(fx.ended),
    fx' = { ...fx, ended: true, lockAt: if (fx.reg.contains(fx.lockAt)) 0 else fx.lockAt },
    now' = now, keepMove, snap' = snap, req' = req, dest' = dest, st' = st, keepGhost, sh' = sh, cm' = cm, gh' = gh,
  }
  // 中止した試みの abort が P に届く
  action abortLand = all {
    cm.oldI != 0,
    cm' = cm.with("oldI", 0),
    now' = now, keepMove, snap' = snap, req' = req, dest' = dest, st' = st, keepGhost, sh' = sh, fx' = fx, gh' = gh,
  }

  action workerStep = any { send, onRefusal, expire }
  action shardStep = any { deliver, answer, shardExpire }
  action step = any { workerStep, shardStep, moveStart, moveEnd, tick, orphanServe, txnEnd, abortLand }

  // ---- 不変条件 ----
  val noRouteFailure = st != NOTOWNER and st != MIGRATING and st != CONFLICT
  val busyOnlyAtDeadline = st != BUSY or now >= B
  val busyNeedsMove = st != BUSY or moved or lateNet
  val busyNoEffect = st != BUSY or not(fx.buffered or fx.applied or fx.committed)
  val noOrphanLock = not(fx.ended and fx.lockAt != 0)
  val retriesInDeadline = not(gh.lateRetry)
  val endsByDeadline = not(gh.pastDl)
  val retrySafe = and { noRouteFailure, busyOnlyAtDeadline, busyNeedsMove }
  val retrySafeFast = and { retrySafe, st != BUSY }
  val waitSafe = and { retrySafe, busyNoEffect, noOrphanLock, retriesInDeadline }
  val waitSafeTimely = and { waitSafe, endsByDeadline }

  // ---- witness ----
  val witnessBusy = not(st == BUSY)
  // 受け取り中の子に待たされ、期限の刻みを越えてから答える (実装の形)
  val witnessDoneLate = not(st == DONE and gh.pastDl)
  // 子に MW 回待たされた後で、答える
  val witnessDoneAfterWaits = not(st == DONE and sh.waits >= 2)
  // シャードが尋ね直した後で、答える
  val witnessReaskDone = not(st == DONE and gh.didReask)
  // やり直しの試みの prepare が、P で、自分の中止した試みの intent に当たり、数えずに確定する
  val witnessOwnIgnored = not(st == DONE and cm.metOld)

  // ---- 活性 ----
  val vars = (now, owner, moving, moveAt, movesNow, snap, req, dest, st, refusedAt, nref, moved, lateNet, sh, fx, cm, gh)
  temporal fairness = and {
    weakFair(workerStep, vars), weakFair(shardStep, vars), weakFair(moveEnd, vars), weakFair(tick, vars), weakFair(abortLand, vars),
  }
  temporal stmtEnds = fairness implies eventually(st != RUNNING)
}

// ---- 写しの確かめ: M23m の m23m_green と同じ場面と規則 (CUT = 1 は M23m の expire) -------------------------------------------------
module m23p_wait_calib {
  import m23p_wait_core(KIND = 0, CUT = 1, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 0, MAXT = 3, MAXMOVES = -1).*
}

// ---- 問い 2 (a): 期限で待ちを切らない形 (実装)。MOVE_WAITS が待ちの回数を抑える --------------------------------------------------

// 実装の形。受け取りが刻みをまたぐ。文は終わり、移動では失敗しないが、1 回の待ちが期限を越える
module m23p_wait_impl {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 3, MAXT = 3, MAXMOVES = -1).*
  // 刻み 0 に始まった受け取りが、刻み 2 (期限) を越えて刻み 3 まで続く。子は、その間、文を待たせ、受け取り終えた後に答える
  run lateAnswerTest =
    init.then(send).then(moveStart).then(deliver).then(onRefusal)       // A は not owner で断る。Worker は B へ送り直す
        .then(send).then(deliver)                                        // B は受け取り中。文は B で待つ
        .expect(req == R_WAIT and sh.waits == 1)
        .then(tick).then(tick).then(tick)                                // 刻み 3。期限を越えた
        .then(moveEnd).then(deliver)
        .expect(st == DONE and now == 3 and not(endsByDeadline) and waitSafe)
}
// 網が要求を、刻みをまたいで遅らせる。範囲が子を出て戻り、遅れた要求がまた待たされる形でも、MOVE_WAITS 回で終わる
module m23p_wait_impl_delay {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 1, DELAY = true, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: 待つ回数に上限がない。範囲が子を出て戻るたびに、遅れて届いた要求がまた待たされ、期限を見ないので、文は終わらない
module m23p_wait_red_no_bound {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 1, DELAY = true, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// シャードの期限。待つ回数に上限がなくても、文は期限の刻みのうちに終わる
module m23p_wait_shard {
  import m23p_wait_core(KIND = 0, CUT = 2, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
module m23p_wait_shard_delay {
  import m23p_wait_core(KIND = 0, CUT = 2, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 1, DELAY = true, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}

// ---- 問い 2 (b): 悲観の書き込みの行ロックと、捨てた試みの遅れた答え --------------------------------------------------------------

// 実装の形 (切らない)
module m23p_lock_impl {
  import m23p_wait_core(KIND = 1, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
// 赤: Worker が期限で待ちを切る。遅れた答えは使わず、ロックを取る要求は送る前に unlock の宛先に数える。それでも、捨てた要求が、取引の
// unlock の後に行ロックを取り、ロックは lease の期限まで残る
module m23p_lock_worker_cut {
  import m23p_wait_core(KIND = 1, CUT = 1, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = true,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
  run orphanLockTest =
    init.then(send).then(moveStart).then(deliver).then(onRefusal)
        .then(send).then(deliver)                                        // 文は、受け取り中の B で待つ。B は unlock の宛先に数えてある
        .then(tick).then(tick).then(expire)                              // 期限。Worker は SQLITE_BUSY で終える
        .then(txnEnd)                                                    // 利用者が ROLLBACK する。unlock は B に届く (ロックはまだない)
        .then(moveEnd).then(orphanServe)                                 // 捨てた要求を、B が後で処理し、行ロックを取る
        .expect(st == BUSY and busyNoEffect and not(noOrphanLock))
}
// 赤: 同上で、Worker が遅れた答えを使う。SQLITE_BUSY で終わった文の書き込みが、取引に溜まる
module m23p_lock_red_late {
  import m23p_wait_core(KIND = 1, CUT = 1, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = true, REG_SEND = true,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
// シャードの期限。Worker は、どの要求の答えも待つので、捨てた要求も遅れた答えもない
module m23p_lock_shard {
  import m23p_wait_core(KIND = 1, CUT = 2, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}

// ---- 問い 4: autocommit の文の期限 -----------------------------------------------------------------------------------------------

// 1 シャードの書き込み。実装の形
module m23p_auto_impl {
  import m23p_wait_core(KIND = 2, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
// 赤: Worker が期限で待ちを切る。SQLITE_BUSY と答えた書き込みを、シャードが後で適用する
module m23p_auto_red_cut {
  import m23p_wait_core(KIND = 2, CUT = 1, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
module m23p_auto_shard {
  import m23p_wait_core(KIND = 2, CUT = 2, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 2, MAXT = 3, MAXMOVES = -1).*
}
// 複数のシャードに書く文。中の文と中の確定が、外の文の 1 つの期限を分け合う。範囲の移動による断りは、競合の回数に数えない
module m23p_auto2_impl {
  import m23p_wait_core(KIND = 4, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: 中の確定が、自分の期限を持つ。外の文の期限の後に、やり直しを決める
module m23p_auto2_red_fresh_deadline {
  import m23p_wait_core(KIND = 4, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = false, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: 範囲の移動による断りを、外の文の競合のやり直しの回数に数える (2c2d423 より前の形)
module m23p_auto2_red_counted {
  import m23p_wait_core(KIND = 4, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = true, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: OWN_ABORTED がない。中の確定のやり直しが、自分の中止した試みの intent に当たり、外の文の新しい取引も、その intent に当たる
module m23p_auto2_red_own {
  import m23p_wait_core(KIND = 4, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = false, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}

// ---- 問い 3: COMMIT の期限 -------------------------------------------------------------------------------------------------------

// 実装の形 (不変条件 B の後: 送り出している親は、Worker の範囲表が古ければ not owner で断り、受け取り中の子は MOVE_WAITS 回待つ)。
// OWN_ABORTED と NEW_ID を入れた後
module m23p_commit_impl {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 不変条件 B の前の形: 移動の全体のあいだ、確定を migrating で断る (問いの前提)。Worker は、待ってからやり直す
module m23p_commit_pre_b {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = false, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: OWN_ABORTED がない。やり直しの prepare が、P で、自分の中止した試みの intent に当たる (intent on)
module m23p_commit_red_own {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = false, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: NEW_ID がない。受け取り中の子の migrating (MOVE_WAITS を使い切った後。モデルでは MW = 0) の後のやり直しが同じ ID になり、anchor が
// 記録した中止を答える。不変条件 B の後、子は待つので、MW が残っていれば、この断りは届かない (m23p_commit_impl では緑)
module m23p_commit_red_same_id {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 0, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = false, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: Worker が期限で COMMIT の待ちを切る。SQLITE_BUSY と答えた取引が、後で確定する
module m23p_commit_red_cut {
  import m23p_wait_core(KIND = 3, CUT = 1, MW = 2, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
module m23p_commit_shard {
  import m23p_wait_core(KIND = 3, CUT = 2, MW = -1, ASKS = false, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 4, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}

// ---- 問い 6 の上限: シャードの中の尋ね直し ----------------------------------------------------------------------------------------

// 直す形: 到着の待ちから尋ね直し、REASKS を超えたら migrating で答える (Worker が、期限のうちにやり直す)
module m23p_reask_bounded {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = true, NA = 1, RX = 1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: 尋ね直す回数に上限がない。範囲が出て行って戻り続けると、シャードの中の尋ね直しが続き、Worker は期限を見ないので、文は終わらない
module m23p_reask_red_unbounded {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = true, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: いまのコードの REASKS。超えたら競合 (a range kept moving away and back ...) で、利用者に返る
module m23p_reask_red_conflict {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = true, NA = 1, RX = 1, OVER = 0, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: いまのコード。入口の group not arrived の競合 (m23p_enter_today_read の、時刻と網のある形)
module m23p_reask_today {
  import m23p_wait_core(KIND = 0, CUT = 0, MW = 2, ASKS = true, NA = 0, RX = 8, OVER = 0, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}
// 赤: COMMIT の anchor の形 (driveStep の Reask は、到着の待ちを通らない)。範囲が来て (尋ねる理由)、出て行って、戻り始める (移動 3 回)
// だけで、戻る移動の受け取りの間に REASKS を使い切り、競合で失敗する
module m23p_reask_red_anchor {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 2, ASKS = true, NA = 2, RX = 1, OVER = 0, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = 3).*
}
// 同じ 3 回の移動で、到着の待ちから尋ね直す形は、REASKS を使い切らない (いまの REASKS の競合のままでも)。尋ね直しの数は、移動の数で抑えられる
module m23p_reask_three_moves {
  import m23p_wait_core(KIND = 3, CUT = 0, MW = 2, ASKS = true, NA = 1, RX = 1, OVER = 0, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = 3).*
}
// シャードの期限があれば、尋ね直す回数に上限がなくても、文は期限のうちに終わる
module m23p_reask_shard {
  import m23p_wait_core(KIND = 0, CUT = 2, MW = -1, ASKS = true, NA = 1, RX = -1, OVER = 1, LATE = false, REG_SEND = false,
                        OWN = true, NEWID = true, SHARED = true, COUNTED = false, CONF = 1,
                        WAIT_CHILD = true, MOVE_RATE = true, K = 2, DELAY = false, PULL_TICKS = 1, MAXT = 3, MAXMOVES = -1).*
}

// =====================================================================================================================================
// 問い 1: 確定のやり直しの ID と、baton の再送 (M17 の続き)
//
// 2PC の ID は、試み k で fp(中身, k) である (k = 0 は前と同じ fp(中身)。Txn.commit の swaps)。中身は、時点と、参加者ごとの書き込み、
// 読んだ範囲、頼るものなので、取引の範囲表で決まる。応答を失った COMMIT を、同じ baton から別の Worker が送り直すと、k は 0 から
// 数え直し、範囲表は、その Worker のものになる。
//
// 舞台。取引は 1 つで、続きも 1 つ (同じ baton の COMMIT を、Worker 1 と、送り直しの Worker 2 が実行する)。ほかの接続は書かない。
// 行 x1 は P にあって動かない。行 x2 は、範囲の移動 1 回で Q から R へ動く (mv: 0 は Q、1 は移動の途中、2 は R)。範囲表 r は、0 (Q) か
// 1 (R) である。移動の途中は、Q は not owner で、R は受け取り中として断る (どちらも、範囲の移動による断りで、anchor は中止を記録する)。
// 試みは、anchor での始まり (記録があれば、それを答える。同じ ID の実行は 1 つずつ: M17 の SERIALIZE)、参加者ごとの prepare、決着に
// 分ける。決着は、全部の参加者の答えを待つ。中止した試みの intent は、abort が届くまで残る (abortLand)。確定した試みの intent は、phase 2 で適用される。
// Worker は、範囲の移動による断りの後、いまの範囲表に取り替えて、次の試みを送る (試みは KMAX 回まで。使い切ったら SQLITE_BUSY)。
//
// 条件。
//   RESEND       Worker 2 が、同じ COMMIT を送り直す。0 送り直さない。1 Worker 1 が答えた後 (応答を失った利用者の送り直し)。
//                2 Worker 1 が始めた後のいつでも (Worker 1 と並んで走ることもある)。範囲表は、Worker 2 のもの (古いこともある)
//   IDK          試みの番号。0 いまのコード (Worker のやり直しの回数)。1 同じ中身でのやり直しの回数 (範囲表が替わったら 0 に戻す)
//   NEWID        M24d の NEW_ID。false は、やり直しも同じ fp(中身)
//   OWNA         やり直しの prepare が、同じ取引のほかの試みの intent をどう数えるか。0 数える (競合)。1 Worker が中止と答えられた試みの
//                ID を載せ、それだけを数えずに消す (M24d と M23k の OWN_ABORTED。消してから確かめる)。2 赤: 取引の ID が同じなら数えない
//                (lockIdOf で見分ける形)。3 1 と同じだが、消さずに残す (abort が消す)
//   ABORT_PREFIX 赤: 参加者の abort が、取引の ID の同じ intent を全部消す
//   REC_MOVED    anchor は、範囲の移動で中止した記録の ID の COMMIT に、移動による断りを答える (いまは conflict: aborted)
//   OWNC         参加者は、同じ続きの別の試みの版と intent を、続きのものとして扱う。適用された版か、確定と決まった試みの intent があれば、
//                「続きは確定した」と答え、anchor は自分の試みを中止して、Worker に確定を答える。中止と決まった試みの intent は数えずに消す。
//                決まっていない試みの intent は、決まるまで待つ。2PC の ID が、範囲表に依らない続きの指紋を含むことが前提である
//
// invariant
//   writeOnce       1 つの続きの試みは、高々 1 つ確定する
//   noLostAck       確定と答えた続きの書き込みは、intent が残っていなければ、確定した 1 つの試みの値で、両方の行に適用されている (M17)
//   noWrongRefusal  失敗 (競合、中止) を答えるのは、そのとき、続きのどの試みも確定しておらず、同じ続きを実行しているほかの Worker も
//                   ないときだけである (M17 のものを、試みと送り直しに広げた。答えの後に始まった送り直しが確定するのは、利用者が COMMIT を
//                   やり直したのと同じで、前の答えを誤りにしない)
//   noWrongBusy     同じく、SQLITE_BUSY を答えるのは、そのときだけである
//   noRouteFailure  利用者に、競合も中止も答えない (ほかの接続は書かないので、どれも移動と再送だけが起こしたものである)
// =====================================================================================================================================
module m23p_id_core {
  const RESEND: int
  const IDK: int
  const NEWID: bool
  const OWNA: int
  const ABORT_PREFIX: bool
  const REC_MOVED: bool
  const OWNC: bool
  const KMAX: int

  pure val IDS = Set(0, 1, 2, 10, 11, 12)    // 試みの ID: 範囲表 r * 10 + 番号
  pure val PARTS = Set(1, 2)                 // 1: x1 (P)、2: x2 (Q か R)
  pure val WS = Set(1, 2)
  // 記録
  pure val NONE = 0
  pure val COMMITTED = 1
  pure val ABORT_MOVED = 2
  pure val ABORT_CONFLICT = 3
  // 参加者の答え
  pure val A_NONE = 0
  pure val A_OK = 1
  pure val A_MOVED = 2
  pure val A_CONFLICT = 3
  pure val A_OWN = 4
  // 利用者への答え
  pure val T_NONE = 0
  pure val T_COMMITTED = 1
  pure val T_CONFLICT = 2
  pure val T_ABORTED = 3
  pure val T_BUSY = 4

  // Worker の COMMIT の実行。st: 0 まだ、1 実行中、2 答えた。ph: 0 試みを始める、1 prepare の答えを待つ。abl: 中止と答えられた試みの ID。
  // wd、wb: ghost。失敗 (競合か中止)、SQLITE_BUSY を、答えてはいけないときに答えた
  type Wk = { st: int, r: int, k: int, same: int, ph: int, a1: int, a2: int, told: int, abl: Set[int], wd: bool, wb: bool }

  var mv: int
  var rec: int -> int
  var running: Set[int]
  var intents: int -> Set[int]
  var applied: int -> int
  var w: int -> Wk

  pure val idle: Wk = { st: 0, r: 0, k: 0, same: 0, ph: 0, a1: 0, a2: 0, told: T_NONE, abl: Set(), wd: false, wb: false }
  def cur: int = if (mv >= 1) 1 else 0
  def committedIds: Set[int] = IDS.filter(i => rec.get(i) == COMMITTED)
  // Worker i が、いま失敗を答えると誤りか。続きの試みがもう確定しているか、同じ続きを実行しているほかの Worker がある (その試みは、
  // まだ確定し得る)
  def failWrong(i: int): bool = committedIds != Set() or WS.exists(j => j != i and w.get(j).st == 1)
  def failed(i: int, x: Wk, t: int): Wk =
    { ...x, st: 2, told: t, wd: x.wd or (t != T_BUSY and failWrong(i)), wb: x.wb or (t == T_BUSY and failWrong(i)) }
  pure def idOf(x: Wk): int = x.r * 10 + (if (not(NEWID)) 0 else if (IDK == 0) x.k else x.same)
  pure def ansOf(x: Wk, p: int): int = if (p == 1) x.a1 else x.a2
  pure def setAns(x: Wk, p: int, a: int): Wk = if (p == 1) x.with("a1", a) else x.with("a2", a)
  // 範囲の移動で断られた試みの後。いまの範囲表に取り替えて、次の試みへ
  def retried(i: int, x: Wk, id: int): Wk =
    if (x.k + 1 >= KMAX) failed(i, x, T_BUSY)
    else { ...x, r: cur, k: x.k + 1, same: if (cur == x.r) x.same + 1 else 0, ph: 0, a1: A_NONE, a2: A_NONE, abl: x.abl.union(Set(id)) }

  action init = all {
    mv' = 0, rec' = IDS.mapBy(_ => NONE), running' = Set(), intents' = PARTS.mapBy(_ => Set()), applied' = PARTS.mapBy(_ => -1),
    w' = WS.mapBy(i => if (i == 1) { ...idle, st: 1 } else idle),
  }
  action moveStart = all { mv == 0, mv' = 1, rec' = rec, running' = running, intents' = intents, applied' = applied, w' = w }
  action moveEnd = all { mv == 1, mv' = 2, rec' = rec, running' = running, intents' = intents, applied' = applied, w' = w }
  // 応答を失った利用者が、同じ COMMIT を、別の Worker に送り直す。その Worker の範囲表は、古いこともある
  action resend(r: int): bool = all {
    RESEND > 0, w.get(2).st == 0, if (RESEND == 1) w.get(1).st == 2 else w.get(1).st != 0, r <= cur,
    w' = w.set(2, { ...idle, st: 1, r: r }),
    mv' = mv, rec' = rec, running' = running, intents' = intents, applied' = applied,
  }
  // anchor に試みが届く。同じ ID の実行は 1 つずつ。記録があれば、それを答える
  action begin(i: int): bool = all {
    val x = w.get(i)
    val id = idOf(x)
    val r = rec.get(id)
    all {
      x.st == 1, x.ph == 0, not(running.contains(id)),
      if (r == NONE) all { running' = running.union(Set(id)), w' = w.set(i, { ...x, ph: 1, a1: A_NONE, a2: A_NONE }) }
      else if (r == COMMITTED) all { running' = running, w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }) }
      else if (r == ABORT_MOVED and REC_MOVED) all { running' = running, w' = w.set(i, retried(i, x, id)) }
      else all { running' = running, w' = w.set(i, failed(i, x, T_ABORTED)) },
      mv' = mv, rec' = rec, intents' = intents, applied' = applied,
    }
  }
  // 参加者 p が prepare に答える
  action prep(i: int, p: int): bool = all {
    val x = w.get(i)
    val id = idOf(x)
    val others = intents.get(p).exclude(Set(id))
    val moved = p == 2 and ((x.r == 0 and mv >= 1) or (x.r == 1 and mv == 1))
    val ownDone = OWNC and (applied.get(p) >= 0 or others.exists(j => rec.get(j) == COMMITTED))
    val ownPending = OWNC and others.exists(j => rec.get(j) == NONE)
    val conflict = not(OWNC) and or {
      applied.get(p) >= 0,                                          // T より後の版 (同じ続きの、確定した試みのもの)
      OWNA == 0 and others != Set(),
      (OWNA == 1 or OWNA == 3) and others.exists(j => not(x.abl.contains(j))),
    }
    // 数えずに消す intent (中止と決まった試みのもの)
    val cleaned = if (OWNC) others.filter(j => rec.get(j) >= ABORT_MOVED) else if (OWNA == 1) others.filter(j => x.abl.contains(j)) else Set()
    val a = if (moved) A_MOVED else if (ownDone) A_OWN else if (conflict) A_CONFLICT else A_OK
    all {
      x.st == 1, x.ph == 1, ansOf(x, p) == A_NONE,
      moved or ownDone or not(ownPending),                          // OWNC: 決まっていない同じ続きの試みの intent は、決まるまで待つ
      w' = w.set(i, setAns(x, p, a)),
      intents' = if (a == A_OK) intents.set(p, intents.get(p).exclude(cleaned).union(Set(id))) else intents,
      mv' = mv, rec' = rec, running' = running, applied' = applied,
    }
  }
  // anchor が決める。全部の参加者の答えを待つ (driveStep は prepare を並べて送り、全部の答えを受けてから決める)。全部が ok なら確定。
  // 「続きは確定した」の答えがあれば、それを答える。ほかに断った参加者があれば、その答えの 1 つを理由に中止する
  action decide(i: int, why: int): bool = all {
    val x = w.get(i)
    val id = idOf(x)
    val ans = Set(x.a1, x.a2)
    all {
      x.st == 1, x.ph == 1, not(ans.contains(A_NONE)),
      or {
        why == A_OK and ans == Set(A_OK),
        why == A_OWN and ans.contains(A_OWN),
        why >= A_MOVED and why != A_OWN and ans.contains(why) and not(ans.contains(A_OWN)),
      },
      running' = running.exclude(Set(id)),
      if (why == A_OK) all { rec' = rec.set(id, COMMITTED), w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }) }
      else if (why == A_OWN) all { rec' = rec.set(id, ABORT_CONFLICT), w' = w.set(i, { ...x, st: 2, told: T_COMMITTED }) }
      else if (why == A_MOVED) all { rec' = rec.set(id, ABORT_MOVED), w' = w.set(i, retried(i, x, id)) }
      else all { rec' = rec.set(id, ABORT_CONFLICT), w' = w.set(i, failed(i, x, T_CONFLICT)) },
      mv' = mv, intents' = intents, applied' = applied,
    }
  }
  action abortLand(id: int, p: int): bool = all {
    rec.get(id) >= ABORT_MOVED, intents.get(p).contains(id),
    intents' = intents.set(p, if (ABORT_PREFIX) Set() else intents.get(p).exclude(Set(id))),
    mv' = mv, rec' = rec, running' = running, applied' = applied, w' = w,
  }
  action phase2(id: int, p: int): bool = all {
    rec.get(id) == COMMITTED, intents.get(p).contains(id),
    applied' = applied.set(p, id), intents' = intents.set(p, intents.get(p).exclude(Set(id))),
    mv' = mv, rec' = rec, running' = running, w' = w,
  }

  action step = {
    nondet i = WS.oneOf()
    nondet p = PARTS.oneOf()
    nondet id = IDS.oneOf()
    nondet why = Set(A_OK, A_MOVED, A_CONFLICT, A_OWN).oneOf()
    nondet r = Set(0, 1).oneOf()
    any { moveStart, moveEnd, resend(r), begin(i), prep(i, p), decide(i, why), abortLand(id, p), phase2(id, p) }
  }

  // ---- 不変条件 ----
  def quiet: bool = PARTS.forall(p => intents.get(p) == Set())
  def toldCommitted: bool = WS.exists(i => w.get(i).told == T_COMMITTED)
  val writeOnce = committedIds.size() <= 1
  val noLostAck = (quiet and toldCommitted) implies committedIds.exists(c => PARTS.forall(p => applied.get(p) == c))
  val noForeignApply = PARTS.forall(p => applied.get(p) < 0 or rec.get(applied.get(p)) == COMMITTED)
  val noWrongRefusal = WS.forall(i => not(w.get(i).wd))
  val noWrongBusy = WS.forall(i => not(w.get(i).wb))
  val noRouteFailure = WS.forall(i => w.get(i).told != T_CONFLICT and w.get(i).told != T_ABORTED)
  val idSafe = and { writeOnce, noLostAck, noForeignApply }
  val idGreen = and { idSafe, noWrongRefusal, noRouteFailure }
  val idGreenSeq = and { idGreen, noWrongBusy }

  // ---- witness ----
  // 中身の違う 2 つの試み (範囲表が違う) の一方が確定し、もう一方が、その確定の版か intent との競合で断られる (いまのコードが頼る形)
  val witnessTwoContents = not(IDS.exists(c => IDS.exists(j => c / 10 != j / 10 and rec.get(c) == COMMITTED and rec.get(j) == ABORT_CONFLICT)))
  // Worker 1 がやり直した試みで確定した後、送り直しの Worker 2 も、確定と答える
  val witnessResendCommitted = not(w.get(1).k >= 1 and committedIds != Set() and w.get(2).told == T_COMMITTED)
  // 送り直しが、Worker 1 の試みと並んで走り、Worker 1 の確定の後に答える
  val witnessResendConcurrent = not(w.get(2).told == T_COMMITTED and w.get(1).told == T_COMMITTED and w.get(2).k >= 1)
}

// ---- 問い 1: いまの規則 (NEW_ID と、中止と答えられた試みの ID を載せる OWN_ABORTED) -------------------------------------------------

// 送り直しがなければ、どの性質も成り立つ
module m23p_id_alone {
  import m23p_id_core(RESEND = 0, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
}
// 送り直しがあっても、2 つの試みが確定することはない (writeOnce)。後の試みは、先の試みの確定 (T より後の版) か intent と競合する
module m23p_id_today {
  import m23p_id_core(RESEND = 2, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
  // Worker 1 の試み 0 は Q に (not owner)、試み 1 は受け取り中の R に断られ、試み 2 (ID 12) が確定する。応答を失い、Worker 2 が、
  // 同じ範囲表 R で送り直す。Worker 2 は試み 0 (ID 10) から数え直し、ID 10 には記録がないので、確定した試みの intent と競合する。
  // 取引は確定したのに、利用者は失敗を受け取る
  run sameRoutingResendTest =
    init.then(moveStart)
        .then(begin(1)).then(prep(1, 1))                                 // Worker 1 の範囲表は古い (Q)。P は ok
        .then(prep(1, 2)).then(decide(1, A_MOVED))                       // Q は not owner。中止 (ID 0)。範囲表を取り替える (R)
        .then(begin(1)).then(prep(1, 1))                                 // 試み 1 (ID 11)。P は、中止した ID 0 の intent を数えない
        .then(prep(1, 2)).then(decide(1, A_MOVED))                       // R は受け取り中。中止 (ID 11)。同じ範囲表で次の試み (ID 12)
        .then(moveEnd).then(begin(1)).then(prep(1, 1)).then(prep(1, 2)).then(decide(1, A_OK))
        .expect(rec.get(12) == COMMITTED)
        .then(resend(1)).then(begin(2))                                  // Worker 2 は、範囲表 R で、試み 0 (ID 10) から数え直す
        .then(prep(2, 1)).then(prep(2, 2)).then(decide(2, A_CONFLICT))   // ID 10 は記録がない。ID 12 の intent と競合する
        .expect(w.get(2).told == T_CONFLICT and idSafe and not(noWrongRefusal))
}

// ---- 問い 1 の赤: 条件を 1 つずつ外す -------------------------------------------------------------------------------------------------

// 赤: OWN_ABORTED が、取引の ID の同じ intent を全部数えない。送り直しの試みが、確定する前の試みの intent を数えずに確定し、2 つ確定する
module m23p_id_red_own_prefix {
  import m23p_id_core(RESEND = 2, IDK = 0, NEWID = true, OWNA = 2, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
}
// 赤: やり直しの prepare が、中止と答えられた試みの intent を数えないが消さず (OWNA = 3)、abort が、取引の ID の同じ intent を全部消す。
// 中止した試みの abort が、確定した試みの intent を、phase 2 の前に消す。どちらか 1 つだけなら破れない (m23p_id_alone は消す形、
// m23p_id_keep_intents は消さない形で、abort は ID の intent だけを消す)
module m23p_id_red_abort_prefix {
  import m23p_id_core(RESEND = 0, IDK = 0, NEWID = true, OWNA = 3, ABORT_PREFIX = true, REC_MOVED = false, OWNC = false, KMAX = 3).*
}
module m23p_id_keep_intents {
  import m23p_id_core(RESEND = 0, IDK = 0, NEWID = true, OWNA = 3, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
}
// 赤: NEW_ID がない。受け取り中の R に断られた試みのやり直しが同じ ID になり、anchor が記録した中止を答える (送り直しがなくても)
module m23p_id_red_same_id {
  import m23p_id_core(RESEND = 0, IDK = 0, NEWID = false, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
}

// ---- 問い 1 の、送り直しに正しく答える形 (持ち主の判断が要る) -----------------------------------------------------------------------

// 同じ続きの試みを参加者が見分け (OWNC)、anchor は、範囲の移動で中止した記録に移動による断りを答える (REC_MOVED)。送り直しが
// Worker 1 と並んで走っても、確定した続きに、競合も中止も答えない。ただし、SQLITE_BUSY は残る (noWrongBusy が破れる): 同じ COMMIT の
// 2 つの実行の一方が、範囲の移動に断られ続けて試みを使い切り、SQLITE_BUSY を答えたとき、もう一方はまだ走っていて、確定し得る
module m23p_id_green_cont {
  import m23p_id_core(RESEND = 2, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = true, OWNC = true, KMAX = 3).*
}
// 同じ規則で、送り直しが Worker 1 の答えの後に始まる (応答を失った利用者の送り直し)。SQLITE_BUSY も、確定した続きには答えない
module m23p_id_green_cont_seq {
  import m23p_id_core(RESEND = 1, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = true, OWNC = true, KMAX = 3).*
}
// 同じ、送り直しが答えの後に始まる形で、いまの規則。確定した続きに、競合か中止を答える
module m23p_id_today_seq {
  import m23p_id_core(RESEND = 1, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = false, OWNC = false, KMAX = 3).*
}
// 赤: OWNC だけ。送り直しの試み 0 が、中止した試みと同じ ID になり、anchor が記録した中止を答える
module m23p_id_red_cont_only {
  import m23p_id_core(RESEND = 1, IDK = 0, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = false, OWNC = true, KMAX = 3).*
}
// 赤: 参加者で見分けず、ID を同じ中身のやり直しの回数で数え (IDK = 1)、記録した移動の中止に断りを答える。送り直しの Worker が、
// Worker 1 の試みと同じ範囲表をたどれば、記録から答えるが、Worker 1 の確定の後に範囲が動くと、ID が合わず、競合する
module m23p_id_red_rec_only {
  import m23p_id_core(RESEND = 1, IDK = 1, NEWID = true, OWNA = 1, ABORT_PREFIX = false, REC_MOVED = true, OWNC = false, KMAX = 3).*
}
