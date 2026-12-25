// Q3b (I3): 自動 Split の「誰が、いつ、始めるか」。Split の手順そのもの (Q3) は変えず、粗い段の列として扱う。
//
// Region の保守が、物理の大きさ (databaseBytes = 生きた行 + 履歴など) が閾値 T 以上で、生きた行だけでも下限 F 以上あり、
// 内側に分割キーがあるときに、分割の希望を MetaDO へ送る。Region は自分では分割しない。MetaDO のアラームが、希望を 1 度に
// 1 つずつ SplitCoordinator で進める。調整役はアラームの実行の中にいるので、どの段でも消え得る。次のアラームは、自分の
// 残した Split を先に片付けてから (未決定なら中止、決定済みなら通知)、希望をやり直す。
//
// 大きさは行数 × 1 行の重さで表す。分割は行数を半分ずつに分け、履歴 (junk) はどちらの子にも偏り得る。
//   - 子が、育たないまま次の分割を望まないための条件は F > T / 2 + 1 行。親の生きた行が T 未満なら、子は F に届かない。
//   - 1 行だけの大きい Region (rows = 1) には内側のキーがなく、望まない。
// DDL との関係は MetaKernel のまま: 予約中の Split があれば非オンライン DDL (取引の中の DDL を含む) は待ち、DDL の予約中は
// Split を始めない。オンライン DDL (索引の作成) は Split と排他にせず、親が書込を断る間だけ進めない。足すのは 2 つ:
// 待っている DDL があればアラームは新しい Split を始めず、Drain の前の Split は DDL に譲って中止する。
module trigger {
  const fault: str
  // deep は、閾値を大きく超えた Region から始めて子の分割までを調べる構成。それ以外は親の分割だけを、全ての相手と組み合わせる。
  const deep: bool
  pure val T = 4
  pure val F = 3
  pure val maxTries = 2
  // 木。i の子は 2i と 2i + 1。望むのは子まで、分割するのは deep なら子まで、それ以外は親だけ (探索の範囲の限り)。
  pure val ids = 1.to(7)
  pure val wishers = Set(1, 2, 3)
  pure val splittable = if (deep) wishers else Set(1)
  type Region = { st: str, rows: int, w: int, junk: int, born: int, grown: bool }
  type Wish = { st: str, tries: int }
  type Split = { p: int, phase: str, alive: bool }
  pure val absent: Region = { st: "absent", rows: 0, w: 1, junk: 0, born: 0, grown: false }
  pure val noWish: Wish = { st: "none", tries: 0 }
  pure val noSplit: Split = { p: 0, phase: "none", alive: false }
  pure val undecided = Set("reserved", "draining", "frozen", "ready")
  pure def live(r: Region): int = r.rows * r.w
  pure def total(r: Region): int = live(r) + r.junk
  pure def pending(s: Split): bool = undecided.contains(s.phase)
  // Region が望み、アラームが始める直前にも確かめる条件。
  pure def qualifies(r: Region, f: str): bool =
    r.st == "active" and total(r) >= T and r.rows >= 2 and (f == "totalOnly" or live(r) >= F)
  // 失敗した試行。上限に達したら、理由 (failed) を残して冷却に入る。
  pure def failed(w: Wish): Wish =
    if (w.st == "none") w else if (w.tries + 1 >= maxTries) { st: "cool", tries: w.tries + 1 } else { st: "wait", tries: w.tries + 1 }
  pure def busy(a: Split, m: Split, ws: int -> Wish): bool =
    a.phase != "none" or m.phase != "none" or ids.exists(r => ws.get(r).st == "open" or ws.get(r).st == "wait")

  var regs: int -> Region
  var routes: Set[int]
  // Region から MetaDO へ配送中の希望。遅れて届くことも、同じものが何度も送られることもある。
  var mail: Set[int]
  // MetaDO の希望の表。open = 始めてよい、wait = 失敗か譲った後の待ち、cool = 諦めた後の冷却 (理由つき)。
  var wishes: int -> Wish
  // アラームの中の調整役の Split と、運用者の splitRegion の Split。alive は調整役が生きているか。
  var auto: Split
  var manual: Split
  // 運用者の Split を、アラームが中止してよくなった (猶予が過ぎた)。
  var ripe: bool
  var armed: bool
  // 非オンライン DDL (取引の中の DDL を含む): idle | waiting | holding。
  var ddl: str
  // オンライン DDL (索引の作成) の残りの段。
  var online: int
  var left: { crash: int, fail: int, ddl: int, manual: int, thaw: int, write: int, online: int }
  // 検査のための記録。spent は冷却が明けてからの失敗した試行、passed は待つ DDL を追い越した自動 Split、
  // low は生きた行が下限に足りない Region の自動 Split、stale は自分の残した Split を片付けずに終わったアラーム。
  var seen: { spent: int -> int, passed: int, low: bool, stale: int }

  action initWith(rows: int, w: int, junk: int): bool = all {
    regs' = ids.mapBy(i => if (i == 1) { st: "active", rows: rows, w: w, junk: junk, born: 0, grown: false } else absent),
    routes' = Set(1), mail' = Set(), wishes' = ids.mapBy(i => noWish),
    auto' = noSplit, manual' = noSplit, ripe' = false, armed' = false, ddl' = "idle", online' = 0,
    left' = if (deep) { crash: 1, fail: 1, ddl: 1, manual: 0, thaw: 0, write: 1, online: 0 }
            else { crash: 1, fail: 2, ddl: 1, manual: 1, thaw: 1, write: 1, online: 1 },
    seen' = { spent: ids.mapBy(i => 0), passed: 0, low: false, stale: 0 },
  }
  // 最初の Region: 1 つの大きい行、下限に足りないが履歴で閾値を超える Region、下限ちょうど、閾値ちょうど、閾値を大きく超える。
  action init = {
    nondet shape = (if (deep) Set((6, 1, 2)) else Set((1, 4, 0), (2, 1, 2), (3, 1, 2), (4, 1, 0), (4, 1, 2))).oneOf()
    initWith(shape._1, shape._2, shape._3)
  }

  // ---- Region ----

  action write(r: int): bool = all {
    regs.get(r).st == "active", left.write > 0, regs.get(r).rows < 6,
    regs' = regs.setBy(r, x => { ...x, rows: x.rows + 1, grown: true }),
    left' = { ...left, write: left.write - 1 },
    routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, manual' = manual, ripe' = ripe, armed' = armed,
    ddl' = ddl, online' = online, seen' = seen,
  }
  // 行を消す。消した行は、回収されるまで履歴として残る。
  action erase(r: int): bool = all {
    regs.get(r).st == "active", left.write > 0, regs.get(r).rows > 0,
    regs' = regs.setBy(r, x => { ...x, rows: x.rows - 1, junk: x.junk + 1 }),
    left' = { ...left, write: left.write - 1 },
    routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, manual' = manual, ripe' = ripe, armed' = armed,
    ddl' = ddl, online' = online, seen' = seen,
  }
  // 履歴の回収。物理の大きさが縮む。
  action purge(r: int): bool = all {
    regs.get(r).st == "active", regs.get(r).junk > 0,
    regs' = regs.setBy(r, x => { ...x, junk: 0 }),
    routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, manual' = manual, ripe' = ripe, armed' = armed,
    ddl' = ddl, online' = online, left' = left, seen' = seen,
  }
  // 保守のたびに、条件を満たす間は送り直す。MetaDO の側が同じ希望を 1 つにまとめる。
  action wishSend(r: int): bool = all {
    wishers.contains(r), qualifies(regs.get(r), fault), not(mail.contains(r)),
    mail' = mail.union(Set(r)),
    regs' = regs, routes' = routes, wishes' = wishes, auto' = auto, manual' = manual, ripe' = ripe, armed' = armed,
    ddl' = ddl, online' = online, left' = left, seen' = seen,
  }

  // ---- MetaDO: 希望の記録 ----

  // 経路にない Region (退役済み、または分割が済んだ後に届いた希望) は捨てる。既にある希望は、試行の数も待ちも変えない。
  action wishArrive(r: int): bool = {
    val known = routes.contains(r) or fault == "keepRetired"
    val fresh = wishes.get(r).st == "none" or fault == "resetBackoff"
    val after = if (known and fresh) wishes.set(r, { st: "open", tries: 0 }) else wishes
    all {
      mail.contains(r),
      mail' = mail.exclude(Set(r)),
      wishes' = after,
      armed' = (armed or (known and fresh and fault != "noArm")),
      regs' = regs, routes' = routes, auto' = auto, manual' = manual, ripe' = ripe, ddl' = ddl, online' = online,
      left' = left, seen' = seen,
    }
  }
  // 失敗の後の待ちが明ける。アラームはこの時刻に予約してある。
  action tick(r: int): bool = all {
    wishes.get(r).st == "wait",
    wishes' = wishes.set(r, { ...wishes.get(r), st: "open" }),
    regs' = regs, routes' = routes, mail' = mail, auto' = auto, manual' = manual, ripe' = ripe, armed' = armed,
    ddl' = ddl, online' = online, left' = left, seen' = seen,
  }
  // 冷却が明ける。Region がまだ条件を満たしていれば、次の希望から数え直す。
  action thaw(r: int): bool = all {
    wishes.get(r).st == "cool", left.thaw > 0,
    wishes' = wishes.set(r, noWish),
    left' = { ...left, thaw: left.thaw - 1 },
    seen' = { ...seen, spent: seen.spent.set(r, 0) },
    regs' = regs, routes' = routes, mail' = mail, auto' = auto, manual' = manual, ripe' = ripe, armed' = armed,
    ddl' = ddl, online' = online,
  }

  // ---- Split の決定 (Q3 の SPLIT_COMMIT / SPLIT_ABORT) ----

  // 経路の置換・親の退役の証明・親の希望の削除を、1 つのトランザクションで行う。
  pure def children(p: Region, toLeft: bool): (Region, Region) = {
    val half = p.rows / 2
    val child = { st: "active", rows: 0, w: p.w, junk: 0, born: live(p), grown: false }
    ({ ...child, rows: half, junk: if (toLeft) p.junk else 0 }, { ...child, rows: p.rows - half, junk: if (toLeft) 0 else p.junk })
  }
  pure def committedRegs(rs: int -> Region, p: int, toLeft: bool): int -> Region = {
    val c = children(rs.get(p), toLeft)
    rs.set(2 * p, c._1).set(2 * p + 1, c._2)
  }
  pure def committedRoutes(rt: Set[int], p: int): Set[int] = rt.exclude(Set(p)).union(Set(2 * p, 2 * p + 1))
  def committedWishes(p) = if (fault == "keepRetired") wishes else wishes.set(p, noWish)
  // 中止。親を再開させ、その試行を失敗として数える。
  def spentMore(p) = { ...seen, spent: seen.spent.setBy(p, n => if (n > maxTries) n else n + 1) }

  // ---- アラーム ----

  // 自分の残した Split が先。次に、猶予を過ぎた運用者の Split。希望はその後で、1 度に 1 つ。
  action alarmFire = {
    nondet r = ids.oneOf()
    val own = auto.phase != "none"
    all {
      armed, not(auto.alive),
      if (own and fault != "noRecover") recoverAuto
      else if (manual.phase != "none" and ripe) recoverManual
      else serve(r, own),
    }
  }
  action recoverAuto = {
    val p = auto.p
    val done = auto.phase == "committed"
    val ws = if (done) wishes else wishes.setBy(p, failed)
    all {
      regs' = regs.setBy(p, x => { ...x, st: if (done) "retired" else "active" }),
      auto' = noSplit, wishes' = ws,
      seen' = if (done) seen else spentMore(p),
      armed' = busy(noSplit, manual, ws),
      routes' = routes, mail' = mail, manual' = manual, ripe' = ripe, ddl' = ddl, online' = online, left' = left,
    }
  }
  action recoverManual = {
    val p = manual.p
    val done = manual.phase == "committed"
    all {
      regs' = regs.setBy(p, x => { ...x, st: if (done) "retired" else "active" }),
      manual' = noSplit, ripe' = false,
      armed' = busy(auto, noSplit, wishes),
      routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, ddl' = ddl, online' = online, left' = left, seen' = seen,
    }
  }
  // stuck は、自分の残した Split を片付けないまま希望に進んだ回 (noRecover の故障でだけ起こる)。
  action serve(r: int, stuck: bool): bool = {
    val w = wishes.get(r)
    val reg = regs.get(r)
    val seenNow = if (stuck) { ...seen, stale: 1 } else seen
    all {
      w.st == "open",
      if (not(routes.contains(r))) all {
        // 退役した Region の希望。理由 (retired) を残して捨てる。
        wishes' = wishes.set(r, noWish), armed' = busy(auto, manual, wishes.set(r, noWish)),
        auto' = auto, seen' = seenNow,
      } else if (not(qualifies(reg, fault))) all {
        // 縮んだか、内側のキーがなくなった。理由 (shrunk / no interior key) を残して捨てる。大きさが変わったので、試行も数え直す。
        wishes' = wishes.set(r, noWish), armed' = busy(auto, manual, wishes.set(r, noWish)),
        auto' = auto, seen' = { ...seenNow, spent: seenNow.spent.set(r, 0) },
      } else if (stuck) all {
        // 残った予約のせいで reserveSplit が断る。失敗として数える。
        wishes' = wishes.setBy(r, failed), armed' = true, auto' = auto, seen' = seenNow,
      } else all {
        // DDL の予約中と、DDL が待っている間は始めない。運用者の Split が終わるまでも待つ (1 度に 1 つ)。
        splittable.contains(r), ddl != "holding", ddl != "waiting" or fault == "ignoreDdl",
        manual.phase == "none" or (fault == "duplicate" and manual.p == r),
        auto' = { p: r, phase: "reserved", alive: true },
        wishes' = wishes, armed' = true,
        seen' = { ...seen, passed: if (ddl == "waiting") 1 else seen.passed, low: seen.low or live(reg) < F },
      },
      regs' = regs, routes' = routes, mail' = mail, manual' = manual, ripe' = ripe, ddl' = ddl, online' = online, left' = left,
    }
  }

  // ---- アラームの中の調整役 ----

  action autoStep = {
    nondet toLeft = Set(true, false).oneOf()
    autoStepWith(toLeft)
  }
  // toLeft は、親の履歴がどちらの子に偏るか。
  action autoStepWith(toLeft: bool): bool = {
    val p = auto.p
    all {
      auto.alive,
      if (auto.phase == "reserved" and ddl == "waiting" and fault != "ignoreDdl") all {
        // Drain の前に、待っている DDL に譲る。失敗には数えない。
        auto' = noSplit, wishes' = wishes.setBy(p, w => { ...w, st: "wait" }),
        regs' = regs, routes' = routes, seen' = seen, armed' = true,
      } else if (auto.phase == "reserved") all {
        auto' = { ...auto, phase: "draining" }, regs' = regs.setBy(p, x => { ...x, st: "draining" }),
        seen' = { ...seen, passed: if (ddl == "waiting") 1 else seen.passed },
        wishes' = wishes, routes' = routes, armed' = armed,
      } else if (auto.phase == "draining") all {
        auto' = { ...auto, phase: "frozen" }, regs' = regs.setBy(p, x => { ...x, st: "frozen" }),
        wishes' = wishes, routes' = routes, seen' = seen, armed' = armed,
      } else if (auto.phase == "frozen") all {
        auto' = { ...auto, phase: "ready" },
        regs' = regs, wishes' = wishes, routes' = routes, seen' = seen, armed' = armed,
      } else if (auto.phase == "ready") all {
        auto' = { ...auto, phase: "committed" }, regs' = committedRegs(regs, p, toLeft),
        routes' = committedRoutes(routes, p), wishes' = committedWishes(p), seen' = seen, armed' = armed,
      } else all {
        auto.phase == "committed",
        auto' = noSplit, regs' = regs.setBy(p, x => { ...x, st: "retired" }),
        wishes' = wishes, routes' = routes, seen' = seen, armed' = busy(noSplit, manual, wishes),
      },
      mail' = mail, manual' = manual, ripe' = ripe, ddl' = ddl, online' = online, left' = left,
    }
  }
  // 決定の前の失敗 (R2・RPC の誤りなど)。調整役が自分で中止する。
  action autoFail = {
    val p = auto.p
    all {
      auto.alive, pending(auto), left.fail > 0,
      auto' = noSplit, regs' = regs.setBy(p, x => { ...x, st: "active" }),
      wishes' = wishes.setBy(p, failed), seen' = spentMore(p), left' = { ...left, fail: left.fail - 1 },
      armed' = busy(noSplit, manual, wishes.setBy(p, failed)),
      routes' = routes, mail' = mail, manual' = manual, ripe' = ripe, ddl' = ddl, online' = online,
    }
  }
  // アラームの実行が、どの段でも消える。アラームは予約が残っているので、もう一度鳴る。
  action crash = all {
    auto.alive, left.crash > 0,
    auto' = { ...auto, alive: false }, left' = { ...left, crash: left.crash - 1 },
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, manual' = manual, ripe' = ripe, armed' = armed,
    ddl' = ddl, online' = online, seen' = seen,
  }

  // ---- 運用者の splitRegion (Worker の中の調整役) ----

  action manualStart(r: int): bool = all {
    manual.phase == "none", left.manual > 0, splittable.contains(r), routes.contains(r), regs.get(r).st == "active",
    regs.get(r).rows >= 2,
    ddl != "holding", not(pending(auto) and auto.p == r) or fault == "duplicate",
    manual' = { p: r, phase: "reserved", alive: true }, ripe' = false, armed' = true,
    left' = { ...left, manual: left.manual - 1 },
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, ddl' = ddl, online' = online, seen' = seen,
  }
  action manualStep = {
    val p = manual.p
    nondet toLeft = Set(true, false).oneOf()
    all {
      manual.alive,
      if (manual.phase == "reserved") all {
        manual' = { ...manual, phase: "frozen" }, regs' = regs.setBy(p, x => { ...x, st: "frozen" }),
        routes' = routes, wishes' = wishes, armed' = armed,
      } else if (manual.phase == "frozen") all {
        manual' = { ...manual, phase: "committed" }, regs' = committedRegs(regs, p, toLeft),
        routes' = committedRoutes(routes, p), wishes' = committedWishes(p), armed' = armed,
      } else all {
        manual.phase == "committed",
        manual' = noSplit, regs' = regs.setBy(p, x => { ...x, st: "retired" }),
        routes' = routes, wishes' = wishes, armed' = busy(auto, noSplit, wishes),
      },
      ripe' = ripe, mail' = mail, auto' = auto, ddl' = ddl, online' = online, left' = left, seen' = seen,
    }
  }
  action manualDie = all {
    manual.alive, left.crash > 0,
    manual' = { ...manual, alive: false }, left' = { ...left, crash: left.crash - 1 },
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, ripe' = ripe, armed' = armed,
    ddl' = ddl, online' = online, seen' = seen,
  }
  action graceOver = all {
    manual.phase != "none", not(ripe),
    ripe' = true,
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, manual' = manual, armed' = armed,
    ddl' = ddl, online' = online, left' = left, seen' = seen,
  }

  // ---- DDL ----

  action ddlArrive = all {
    ddl == "idle", left.ddl > 0,
    ddl' = "waiting",
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, manual' = manual, ripe' = ripe,
    armed' = armed, online' = online, left' = left, seen' = seen,
  }
  // 予約中の Split があれば断られ、取り直す。進行中のオンライン DDL は、DDL の側が先に終わらせる。
  action ddlAcquire = all {
    ddl == "waiting", not(pending(auto)), not(pending(manual)), online == 0,
    ddl' = "holding",
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, manual' = manual, ripe' = ripe,
    armed' = armed, online' = online, left' = left, seen' = seen,
  }
  action ddlFinish = all {
    ddl == "holding",
    ddl' = "idle", left' = { ...left, ddl: left.ddl - 1 },
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, manual' = manual, ripe' = ripe,
    armed' = armed, online' = online, seen' = seen,
  }
  action onlineStart = all {
    online == 0, left.online > 0, ddl != "holding",
    online' = 2, left' = { ...left, online: left.online - 1 },
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, manual' = manual, ripe' = ripe,
    armed' = armed, ddl' = ddl, seen' = seen,
  }
  // 索引の作成の 1 段。書込を断っている親がある間は届け直しを待つ。Split の予約は妨げにならない。
  action onlineStep = all {
    online > 0, routes.forall(r => regs.get(r).st == "active"),
    online' = online - 1,
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, manual' = manual, ripe' = ripe,
    armed' = armed, ddl' = ddl, left' = left, seen' = seen,
  }

  action step = any {
    alarmFire, autoStep, autoFail, crash, manualStep, manualDie, graceOver,
    ddlArrive, ddlAcquire, ddlFinish, onlineStart, onlineStep,
    nondet r = ids.oneOf()
    any { write(r), erase(r), purge(r), wishSend(r), wishArrive(r), tick(r), thaw(r), manualStart(r) },
  }

  // ---- 守ること ----

  // 同じ Region の分割は 2 つ同時に進まない。経路は、どの時点でもキー空間をちょうど 1 度ずつ覆う。
  pure def weight(r: int): int = if (r == 1) 4 else if (r <= 3) 2 else 1
  val oneSplitPerRegion = and {
    not(pending(auto) and pending(manual) and auto.p == manual.p),
    routes.fold(0, (s, r) => s + weight(r)) == 4,
    routes.forall(r => regs.get(r).st != "absent" and regs.get(r).st != "retired"),
  }
  // 希望は、経路にある Region のものだけが残る。分割が済んだ Region と退役した Region の希望は、理由つきで捨てられている。
  val noStaleWish = ids.forall(r => wishes.get(r).st != "none" implies routes.contains(r))
  // 仕事が残る間、アラームは必ず予約されている (希望が届いたのに誰も起きない、ということがない)。
  val noLostWakeup = busy(auto, manual, wishes) implies armed
  // 読み書きを断っている Region には、決着していない Split が必ずある。調整役が消えても、断ったまま忘れられない。
  val noOrphanFreeze = routes.forall(r => regs.get(r).st != "active" implies
    ((auto.p == r and auto.phase != "none") or (manual.p == r and manual.phase != "none")))
  // 自分の残した Split は、次のアラームが片付ける。
  val deadSplitRecovered = seen.stale == 0
  val wishSettled = noStaleWish and noLostWakeup and noOrphanFreeze and deadSplitRecovered
  // 1 つの Region に使う試行は、冷却が明けるまで maxTries まで。同じ希望が何度届いても増えない。
  val noSpin = ids.forall(r => seen.spent.get(r) <= maxTries)
  // 待っている DDL を、自動 Split は追い越さない。DDL が待つのは、既に Drain に入った 1 つの切替の間だけ。
  val ddlNotStarved = seen.passed == 0
  // 生きた行が下限に足りない Region は分割しない。履歴や空きページだけで大きく見える Region が、1 行ずつになるまで割れない。
  val noSplitBelowFloor = not(seen.low)
  // 親の生きた行が閾値未満だった子は、育つまで次の分割を望まない。
  val childrenRest = ids.forall(c => {
    val x = regs.get(c)
    (x.st != "absent" and x.born > 0 and x.born < T and not(x.grown)) implies
      (wishes.get(c).st == "none" and not(mail.contains(c)))
  })
  val noEndlessSplit = noSplitBelowFloor and childrenRest
  val safe = oneSplitPerRegion and wishSettled and noSpin and ddlNotStarved and noEndlessSplit

  // ---- 到達できることの確認 (否定が破れる) ----

  // 調整役が消えた後、アラームが片付け、やり直して、同じ Region の分割を終える。
  val noServedAfterCrash = not(left.crash == 0 and left.manual == 1 and regs.get(1).st == "retired" and auto.phase == "none")
  // DDL が、Drain に入った後の切替を待っている。
  val noDdlWaitsCutover = not(ddl == "waiting" and Set("draining", "frozen", "ready").contains(auto.phase))
  // 運用者の Split が進む間、同じ Region の希望が残っている。
  val noContention = not(pending(manual) and wishes.get(manual.p).st == "open")
  // 閾値を大きく超えた Region の子が、もう一度分割される。
  val noSecondSplit = regs.get(4).st == "absent" and regs.get(6).st == "absent"
  // 試行を使い切って冷却に入る。
  val noGiveUp = ids.forall(r => wishes.get(r).st != "cool")
  // 索引の作成が続く間に、自動 Split が経路を公開する。
  val noOnlineAcrossSplit = not(online > 0 and auto.phase == "committed")
}

module q3b_split_trigger {
  import trigger(fault = "none", deep = false).*
  action arrive(r: int): bool = wishSend(r).then(wishArrive(r))
  action cutover = autoStep.then(autoStep).then(autoStep).then(autoStep)
  action whole = cutover.then(autoStep)
  // serve は alarmFire の中の選択。筋書きでは、どの希望を取るかを決めて呼ぶ。
  action fire(r: int): bool = all { armed, not(auto.alive), serve(r, false) }
  action recover = all { armed, not(auto.alive), auto.phase != "none", recoverAuto }

  run servedTest = initWith(4, 1, 0).then(arrive(1)).expect(armed and wishes.get(1).st == "open")
    .then(fire(1)).then(whole).expect(safe and regs.get(1).st == "retired" and routes == Set(2, 3) and not(armed))
    .then(wishSend(2)).fail()
  // どの段で消えても、次のアラームが決着させる。未決定なら親は再開して希望が残り、決定済みなら通知だけを配り直す。
  run crashReservedTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(crash).then(recover)
    .expect(safe and regs.get(1).st == "active" and wishes.get(1) == { st: "wait", tries: 1 } and armed)
    .then(tick(1)).then(fire(1)).then(whole).expect(safe and routes == Set(2, 3) and not(noServedAfterCrash))
  run crashDrainingTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(autoStep).then(crash)
    .expect(regs.get(1).st == "draining").then(recover).expect(safe and regs.get(1).st == "active" and routes == Set(1))
  run crashFrozenTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(autoStep).then(autoStep).then(crash)
    .expect(regs.get(1).st == "frozen").then(recover).expect(safe and regs.get(1).st == "active" and routes == Set(1))
  run crashReadyTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(autoStep).then(autoStep).then(autoStep)
    .then(crash).then(recover).expect(safe and regs.get(1).st == "active" and routes == Set(1))
  run crashCommittedTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(cutover).then(crash)
    .expect(routes == Set(2, 3) and regs.get(1).st == "frozen").then(recover)
    .expect(safe and regs.get(1).st == "retired" and wishes.get(1).st == "none" and not(armed))
  // 失敗を重ねると冷却に入り、同じ希望が届いても始めない。冷却が明ければ、次の希望から数え直す。
  run giveUpTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(autoFail).then(tick(1)).then(fire(1)).then(autoFail)
    .expect(safe and wishes.get(1) == { st: "cool", tries: 2 } and not(armed) and not(noGiveUp))
    .then(arrive(1)).expect(wishes.get(1).st == "cool" and not(armed)).then(fire(1)).fail()
  run thawTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(autoFail).then(tick(1)).then(fire(1)).then(autoFail)
    .then(thaw(1)).then(arrive(1)).then(fire(1)).then(whole).expect(safe and routes == Set(2, 3))
  // 運用者の splitRegion と同じ Region。アラームは待ち、運用者の確定が希望を消す。分割の後に届いた希望も捨てる。
  run operatorTest = initWith(4, 1, 0).then(arrive(1)).then(manualStart(1)).expect(not(noContention))
    .then(fire(1)).fail()
  run operatorWinsTest = initWith(4, 1, 0).then(arrive(1)).then(wishSend(1)).then(manualStart(1))
    .then(manualStep).then(manualStep).expect(safe and wishes.get(1).st == "none" and routes == Set(2, 3))
    .then(wishArrive(1)).expect(safe and wishes.get(1).st == "none").then(manualStep).expect(safe and not(armed))
  run operatorLosesTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(manualStart(1)).fail()
  // 運用者の調整役が消えると、猶予の後にアラームが中止し、その後で希望を進める。
  run operatorDiesTest = initWith(4, 1, 0).then(arrive(1)).then(manualStart(1)).then(manualStep).then(manualDie)
    .then(graceOver).then(alarmFire).expect(safe and regs.get(1).st == "active" and manual.phase == "none")
    .then(fire(1)).then(whole).expect(safe and routes == Set(2, 3))
  // 1 つの大きい行には内側のキーがない。望まない。
  run fatRowTest = initWith(1, 4, 0).then(wishSend(1)).fail()
  // 望んだ後に行が減り、内側のキーがなくなった。アラームは始めずに捨て、止まる。
  run shrunkTest = initWith(3, 1, 2).then(arrive(1)).then(erase(1)).then(fire(1))
    .expect(safe and wishes.get(1).st == "none" and auto.phase == "none" and not(armed)).then(wishSend(1)).fail()
  // 履歴だけで閾値を超える Region は望まない。回収で縮めば、物理の大きさも閾値を下回る。
  run historyTest = initWith(2, 1, 2).then(wishSend(1)).fail()
  run purgeTest = initWith(3, 1, 2).then(arrive(1)).then(purge(1)).then(fire(1))
    .expect(safe and wishes.get(1).st == "none" and not(armed))
  // 取引の中の DDL が予約を持つ間は始めない。終われば進む。
  run ddlHoldsTest = initWith(4, 1, 0).then(ddlArrive).then(ddlAcquire).then(arrive(1)).then(fire(1)).fail()
  run ddlThenSplitTest = initWith(4, 1, 0).then(ddlArrive).then(ddlAcquire).then(arrive(1)).then(ddlFinish)
    .expect(armed).then(fire(1)).then(whole).expect(safe and routes == Set(2, 3))
  // Drain の前に DDL が来たら譲る。DDL が終わってからやり直す。試行には数えない。
  run yieldTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(ddlArrive).then(ddlAcquire).fail()
  run yieldThenServedTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(ddlArrive).then(autoStep)
    .expect(safe and auto.phase == "none" and wishes.get(1) == { st: "wait", tries: 0 }).then(ddlAcquire).then(tick(1))
    .then(fire(1)).fail()
  run yieldServedTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(ddlArrive).then(autoStep).then(ddlAcquire)
    .then(ddlFinish).then(tick(1)).then(fire(1)).then(whole).expect(safe and routes == Set(2, 3))
  // Drain に入った後に来た DDL は、その切替の間だけ待つ。
  run ddlWaitsCutoverTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(autoStep).then(ddlArrive)
    .expect(not(noDdlWaitsCutover)).then(autoStep).then(autoStep).then(autoStep)
    .then(ddlAcquire).expect(safe and ddl == "holding")
  // 索引の作成は Split を待たせず、親が断る間だけ自分が待つ。
  run onlineTest = initWith(4, 1, 0).then(onlineStart).then(arrive(1)).then(fire(1)).then(onlineStep).then(autoStep)
    .then(autoStep).expect(regs.get(1).st == "frozen").then(autoStep).then(autoStep)
    .expect(not(noOnlineAcrossSplit)).then(onlineStep).expect(safe and online == 0)
  run onlineBlockedTest = initWith(4, 1, 0).then(onlineStart).then(arrive(1)).then(fire(1)).then(autoStep)
    .then(onlineStep).fail()
}
module q3b_second_generation {
  import trigger(fault = "none", deep = true).*
  action arrive(r: int): bool = wishSend(r).then(wishArrive(r))
  action fire(r: int): bool = all { armed, not(auto.alive), serve(r, false) }
  // 閾値を大きく超えた Region は、子もまだ下限を超えているので、もう一度割れる。孫は望まない。
  run secondSplitTest = initWith(6, 1, 2).then(arrive(1)).then(fire(1)).then(3.reps(_ => autoStep))
    .then(autoStepWith(true)).then(autoStep).expect(safe and regs.get(2).rows == 3 and regs.get(2).junk == 2)
    .then(wishSend(3)).fail()
  run grandchildrenRestTest = initWith(6, 1, 2).then(arrive(1)).then(fire(1)).then(3.reps(_ => autoStep))
    .then(autoStepWith(true)).then(autoStep).then(arrive(2)).then(fire(2)).then(3.reps(_ => autoStep))
    .then(autoStepWith(false)).then(autoStep).expect(safe and not(noSecondSplit) and routes == Set(3, 4, 5))
    .expect(regs.get(5).rows == 2 and regs.get(5).junk == 2).then(wishSend(5)).fail()
}
module q3b_red_duplicate_auto_split { import trigger(fault = "duplicate", deep = false).* }
module q3b_red_rewish_resets_backoff { import trigger(fault = "resetBackoff", deep = false).* }
module q3b_red_alarm_ignores_waiting_ddl { import trigger(fault = "ignoreDdl", deep = false).* }
module q3b_red_keep_wish_of_retired { import trigger(fault = "keepRetired", deep = false).* }
module q3b_red_wish_does_not_arm { import trigger(fault = "noArm", deep = false).* }
module q3b_red_resume_without_recover { import trigger(fault = "noRecover", deep = false).* }
module q3b_red_trigger_on_total_only { import trigger(fault = "totalOnly", deep = false).* }
