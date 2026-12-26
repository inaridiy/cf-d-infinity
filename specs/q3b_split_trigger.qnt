// Q3b (I3): 自動 Split の「誰が、いつ、始めるか」。Split の手順そのもの (Q3) は変えず、粗い段の列として扱う。
//
// Split を始めるのは MetaDO のアラームだけ。始めるきっかけは 2 種類の希望で、どちらも MetaDO に記録される。
//   - Region の希望: 保守が、物理の大きさ (databaseBytes = 生きた行 + 履歴など) が閾値 T 以上で、生きた行だけでも下限 F 以上あり、
//     内側に分割キーがあるときに送る。失敗すれば間を置いてやり直し、maxTries 回で冷却に入る。冷却が明ければ MetaDO が自分で
//     やり直す (止まっている Region は保守が動かないので、送り直しに頼らない)。
//   - 運用者の splitRegion: 呼んだ側の splitId を持ち、閾値・下限・冷却を通らない。試すのは 1 度だけで、結果 (確定か、理由つきの
//     中止) は splitId で残る。同じ splitId で呼び直せば同じ結果が返る。
// 調整役はアラームの実行の中にいるので、どの段でも消え得る。次のアラームは、自分の残した Split を先に片付けてから (未決定なら
// 中止、決定済みなら通知)、希望に進む。始める者が 1 人で、片付けが先なので、同じ Region の Split が 2 つ予約されることはない
// (それでも重なれば Q3 の reserveSplit が断る)。
//
// アラームの時刻は 0 (すぐ) < 1 (失敗の後の待ち) < 2 (冷却) < 3 (予約なし) の 4 段で表す。残っている仕事の最も早い期限より
// 遅い時刻にアラームが置かれていれば、その仕事は眠ったままになる。
//
// 大きさは行数 × 1 行の重さで表す。分割は、内側のどこかで行を 2 つに分ける (実装は、どちらの子も生きた大きさの 10% 以上を持つ
// 範囲から、半分に最も近い slot の頭を選ぶ。1 つの slot が大きいと半分からずれるので、ここでは半分を仮定しない)。履歴 (junk) は
// どちらの子にも偏り得る。
//   - どちらの子も空でなければ、子の生きた行は親より必ず少ない。生きた行が F に足りない Region は望まないので、割り続けても終わる。
//   - 子が F 以上を持てば、物理の大きさが T に達したときにもう 1 度割れる (親の半分ほどに分かれる普通の場合は、F に届かない)。
//   - 1 行だけの大きい Region (rows = 1) には内側のキーがなく、望まない。
// DDL との関係は MetaKernel のまま: 予約中の Split があれば非オンライン DDL (取引の中の DDL を含む) は待ち、DDL の予約中は
// Split を始めない。オンライン DDL (索引の作成) は Split と排他にせず、親が書込を断る間だけ進めない。足すのは 2 つ:
// 待っている DDL があればアラームは新しい Split を始めず (費用が無いので数えない)、Drain の前の Split は DDL に譲って中止する
// (書き出しを捨てるので、失敗と同じく 1 回の試行に数える)。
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
  // op は運用者の希望から始めた Split。
  type Split = { p: int, phase: str, alive: bool, op: bool }
  pure val absent: Region = { st: "absent", rows: 0, w: 1, junk: 0, born: 0, grown: false }
  pure val noWish: Wish = { st: "none", tries: 0 }
  pure val noSplit: Split = { p: 0, phase: "none", alive: false, op: false }
  pure val undecided = Set("reserved", "draining", "frozen", "ready")
  pure def live(r: Region): int = r.rows * r.w
  pure def total(r: Region): int = live(r) + r.junk
  pure def pending(s: Split): bool = undecided.contains(s.phase)
  pure def lower(a: int, b: int): int = if (a < b) a else b
  // Region が望み、アラームが始める直前にも確かめる条件。
  pure def qualifies(r: Region, f: str): bool =
    r.st == "active" and total(r) >= T and r.rows >= 2 and (f == "totalOnly" or live(r) >= F)
  // 失敗した試行。上限に達したら、理由を残して冷却に入る。
  pure def failed(w: Wish): Wish =
    if (w.st == "none") w else if (w.tries + 1 >= maxTries) { st: "cool", tries: w.tries + 1 } else { st: "wait", tries: w.tries + 1 }
  // 残っている仕事の最も早い期限。片付ける Split・進行中のオンライン DDL・始められる希望は 0、待ちは 1、冷却は 2、何もなければ 3。
  pure def due(a: Split, ws: int -> Wish, os: int -> str, on: int): int =
    if (a.phase != "none" or on > 0 or ids.exists(r => ws.get(r).st == "open" or os.get(r) == "open")) 0
    else if (ids.exists(r => ws.get(r).st == "wait")) 1
    else if (ids.exists(r => ws.get(r).st == "cool")) 2
    else 3

  var regs: int -> Region
  var routes: Set[int]
  // Region から MetaDO へ配送中の希望。遅れて届くことも、同じものが何度も送られることもある。
  var mail: Set[int]
  // MetaDO の Region の希望の表。open = 始めてよい、wait = 失敗か譲った後の待ち、cool = 諦めた後の冷却 (理由つき)。
  var wishes: int -> Wish
  // 運用者の希望と結果 (splitId ごと。ここでは Region ごとに 1 つ): none | open | committed | aborted。
  var ops: int -> str
  // アラームの中の調整役の Split。alive は調整役が生きているか。
  var auto: Split
  var alarm: int
  // 非オンライン DDL (取引の中の DDL を含む): idle | waiting | holding。
  var ddl: str
  // オンライン DDL (索引の作成) の残りの段。
  var online: int
  var left: { crash: int, fail: int, ddl: int, op: int, thaw: int, write: int, online: int }
  // 検査のための記録。spent は冷却が明けてからの、書き出しを始めて捨てた試行。passed は待つ DDL を追い越した Split。
  // low は生きた行が下限に足りない Region の自動 Split。stale は自分の残した Split を片付けずに終わったアラーム。
  // opTries は運用者の 1 つの希望を試した回数。
  var seen: { spent: int -> int, passed: int, low: bool, stale: int, opTries: int }

  action initWith(rows: int, w: int, junk: int): bool = all {
    regs' = ids.mapBy(i => if (i == 1) { st: "active", rows: rows, w: w, junk: junk, born: 0, grown: false } else absent),
    routes' = Set(1), mail' = Set(), wishes' = ids.mapBy(i => noWish), ops' = ids.mapBy(i => "none"),
    auto' = noSplit, alarm' = 3, ddl' = "idle", online' = 0,
    left' = if (deep) { crash: 1, fail: 1, ddl: 1, op: 0, thaw: 0, write: 1, online: 0 }
            else { crash: 2, fail: 2, ddl: 1, op: 1, thaw: 1, write: 1, online: 1 },
    seen' = { spent: ids.mapBy(i => 0), passed: 0, low: false, stale: 0, opTries: 0 },
  }
  // 最初の Region: 1 つの大きい行、下限に足りないが履歴で閾値を超える Region、下限ちょうど、閾値ちょうど、閾値を大きく超える。
  action init = {
    nondet shape = (if (deep) Set((6, 1, 2)) else Set((1, 4, 0), (2, 1, 2), (3, 1, 2), (4, 1, 0), (4, 1, 2))).oneOf()
    initWith(shape._1, shape._2, shape._3)
  }

  // 仕事を受けた要求が呼ぶ ensureArmed。既にあるアラームが期限より遅ければ、前へ動かす。
  def armed(a: Split, ws: int -> Wish, os: int -> str, on: int): int =
    if (fault == "lateAlarm" and alarm != 3) alarm else lower(alarm, due(a, ws, os, on))

  // ---- Region ----

  action write(r: int): bool = all {
    regs.get(r).st == "active", left.write > 0, regs.get(r).rows < 6,
    regs' = regs.setBy(r, x => { ...x, rows: x.rows + 1, grown: true }),
    left' = { ...left, write: left.write - 1 },
    routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, auto' = auto, alarm' = alarm,
    ddl' = ddl, online' = online, seen' = seen,
  }
  // 行を消す。消した行は、回収されるまで履歴として残る。
  action erase(r: int): bool = all {
    regs.get(r).st == "active", left.write > 0, regs.get(r).rows > 0,
    regs' = regs.setBy(r, x => { ...x, rows: x.rows - 1, junk: x.junk + 1 }),
    left' = { ...left, write: left.write - 1 },
    routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, auto' = auto, alarm' = alarm,
    ddl' = ddl, online' = online, seen' = seen,
  }
  // 履歴の回収。物理の大きさが縮む。
  action purge(r: int): bool = all {
    regs.get(r).st == "active", regs.get(r).junk > 0,
    regs' = regs.setBy(r, x => { ...x, junk: 0 }),
    routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, auto' = auto, alarm' = alarm,
    ddl' = ddl, online' = online, left' = left, seen' = seen,
  }
  // 保守が大きさを調べ直すたびに、条件を満たしていれば送る。MetaDO の側が同じ希望を 1 つにまとめる。
  action wishSend(r: int): bool = all {
    wishers.contains(r), qualifies(regs.get(r), fault), not(mail.contains(r)),
    mail' = mail.union(Set(r)),
    regs' = regs, routes' = routes, wishes' = wishes, ops' = ops, auto' = auto, alarm' = alarm,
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
      alarm' = if (fault == "noArm") alarm else armed(auto, after, ops, online),
      regs' = regs, routes' = routes, ops' = ops, auto' = auto, ddl' = ddl, online' = online,
      left' = left, seen' = seen,
    }
  }
  // 運用者の splitRegion。希望を記録して、決着を待つ。呼んだ側が消えても、仕事は最後まで進む。
  action opRequest(r: int): bool = {
    val after = ops.set(r, "open")
    all {
      splittable.contains(r), ops.get(r) == "none", left.op > 0,
      ops' = after, left' = { ...left, op: left.op - 1 },
      alarm' = armed(auto, wishes, after, online),
      regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, ddl' = ddl, online' = online, seen' = seen,
    }
  }
  // 同じ splitId での呼び直し。決着していれば同じ結果を返すだけで、何も変わらない。変わるのは故障のときだけ。
  action opRepeat(r: int): bool = {
    val after = ops.set(r, "open")
    all {
      fault == "opRetry", ops.get(r) == "aborted",
      ops' = after, alarm' = armed(auto, wishes, after, online),
      regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, auto' = auto, ddl' = ddl, online' = online,
      left' = left, seen' = seen,
    }
  }
  // 失敗の後の待ちが明ける時刻になった。アラームはこの時刻かそれより前に置いてある。
  action tick = {
    val after = ids.mapBy(r => if (wishes.get(r).st == "wait") { ...wishes.get(r), st: "open" } else wishes.get(r))
    all {
      ids.exists(r => wishes.get(r).st == "wait"),
      wishes' = after, alarm' = if (alarm == 1) 0 else alarm,
      regs' = regs, routes' = routes, mail' = mail, ops' = ops, auto' = auto,
      ddl' = ddl, online' = online, left' = left, seen' = seen,
    }
  }
  // 冷却が明ける時刻になった。MetaDO が自分でやり直す (Region の送り直しを待たない)。試行は数え直す。
  action thaw = {
    val after = ids.mapBy(r => if (wishes.get(r).st == "cool") { st: "open", tries: 0 }
                               else if (wishes.get(r).st == "wait") { ...wishes.get(r), st: "open" } else wishes.get(r))
    all {
      ids.exists(r => wishes.get(r).st == "cool"), left.thaw > 0,
      wishes' = after, alarm' = if (alarm == 1 or alarm == 2) 0 else alarm,
      left' = { ...left, thaw: left.thaw - 1 },
      seen' = { ...seen, spent: ids.mapBy(r => if (wishes.get(r).st == "cool") 0 else seen.spent.get(r)) },
      regs' = regs, routes' = routes, mail' = mail, ops' = ops, auto' = auto, ddl' = ddl, online' = online,
    }
  }

  // ---- Split の決定 (Q3 の SPLIT_COMMIT / SPLIT_ABORT) ----

  // 経路の置換・親の退役の証明・親の希望の削除を、1 つのトランザクションで行う。cut は、左の子に入る行の数。
  pure def children(p: Region, toLeft: bool, cut: int): (Region, Region) = {
    val child = { st: "active", rows: 0, w: p.w, junk: 0, born: live(p), grown: false }
    ({ ...child, rows: cut, junk: if (toLeft) p.junk else 0 }, { ...child, rows: p.rows - cut, junk: if (toLeft) 0 else p.junk })
  }
  pure def committedRegs(rs: int -> Region, p: int, toLeft: bool, cut: int): int -> Region = {
    val c = children(rs.get(p), toLeft, cut)
    rs.set(2 * p, c._1).set(2 * p + 1, c._2)
  }
  // 分割キーの置き場所。内側ならどこでもよい (左右どちらも 1 行以上)。故障では、最初の行の手前に置く (左の子が空になる)。
  def validCut(rows: int, cut: int): bool = if (fault == "edge") cut == 0 else (cut >= 1 and cut < rows)
  pure def committedRoutes(rt: Set[int], p: int): Set[int] = rt.exclude(Set(p)).union(Set(2 * p, 2 * p + 1))
  def committedWishes(p) = if (fault == "keepRetired") wishes else wishes.set(p, noWish)
  // 書き出しを始めた後に捨てた試行 (失敗・調整役の消失・DDL への譲り)。運用者の希望は 1 度で決着し、Region の希望は試行を 1 つ使う。
  // 数えるのは、中止を決めるのと同じトランザクションである。親への通知 (再開) はその後なので、間で消えても、次のアラームが配り直す。
  def wishesAfterWaste(yielded: bool): int -> Wish =
    if (auto.op or fault == "abortUncounted") wishes
    else if (yielded and fault == "yieldFree") wishes.setBy(auto.p, w => { ...w, st: "wait" })
    else wishes.setBy(auto.p, failed)
  def opsAfterWaste: int -> str = if (auto.op and fault != "abortUncounted") ops.set(auto.p, "aborted") else ops
  def seenAfterWaste = if (auto.op) seen else { ...seen, spent: seen.spent.setBy(auto.p, n => if (n > maxTries) n else n + 1) }

  // ---- アラーム ----

  // 自分の残した Split が先。希望はその後で、1 度に 1 つ。何も始められなければ、次の期限に置き直す。
  action alarmFire = {
    nondet r = ids.oneOf()
    val own = auto.phase != "none"
    all {
      alarm == 0, not(auto.alive),
      if (own and fault != "noRecover") recover
      else any { serveWish(r, own), serveOp(r, own), idle },
    }
  }
  // 未決定なら中止を決め、決定済みなら通知を配り直す。中止を決めた後の通知は、このアラームの続き (autoStep) が配る。
  action recover = all {
    if (pending(auto)) all {
      auto' = { ...auto, phase: "aborted", alive: true },
      wishes' = wishesAfterWaste(false), ops' = opsAfterWaste, seen' = seenAfterWaste, regs' = regs, alarm' = alarm,
    } else delivered,
    routes' = routes, mail' = mail, ddl' = ddl, online' = online, left' = left,
  }
  // 決定を親へ配り終えた。確定なら親は退役し、中止なら親は再開する。
  action delivered = all {
    auto' = noSplit, wishes' = wishes, ops' = ops, seen' = seen, alarm' = due(noSplit, wishes, ops, online),
    regs' = regs.setBy(auto.p, x => { ...x, st: if (auto.phase == "committed") "retired" else "active" }),
  }
  action idle = all {
    due(auto, wishes, ops, online) != 0,
    alarm' = due(auto, wishes, ops, online),
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, auto' = auto, ddl' = ddl, online' = online,
    left' = left, seen' = seen,
  }
  // 始めてよい条件。DDL の予約中と、DDL が待っている間は始めない。
  def mayStart(r: int): bool =
    splittable.contains(r) and ddl != "holding" and (ddl != "waiting" or fault == "ignoreDdl")
  // stuck は、自分の残した Split を片付けないまま希望に進んだ回 (noRecover の故障でだけ起こる)。
  action serveWish(r: int, stuck: bool): bool = {
    val w = wishes.get(r)
    val reg = regs.get(r)
    val seenNow = if (stuck) { ...seen, stale: 1 } else seen
    val dropped = wishes.set(r, noWish)
    all {
      w.st == "open",
      if (not(routes.contains(r))) all {
        // 退役した Region の希望。理由 (retired) を残して捨てる。
        wishes' = dropped, alarm' = due(auto, dropped, ops, online), auto' = auto, seen' = seenNow,
      } else if (not(qualifies(reg, fault))) all {
        // 縮んだか、内側のキーがなくなった。理由 (shrunk / no interior key) を残して捨てる。大きさが変わったので、試行も数え直す。
        wishes' = dropped, alarm' = due(auto, dropped, ops, online), auto' = auto,
        seen' = { ...seenNow, spent: seenNow.spent.set(r, 0) },
      } else if (stuck) all {
        // 残った予約のせいで reserveSplit が断る。失敗として数える。
        wishes' = wishes.setBy(r, failed), alarm' = 0, auto' = auto, seen' = seenNow,
      } else all {
        mayStart(r),
        auto' = { p: r, phase: "reserved", alive: true, op: false },
        wishes' = wishes, alarm' = 0,
        seen' = { ...seen, passed: if (ddl == "waiting") 1 else seen.passed, low: seen.low or live(reg) < F },
      },
      regs' = regs, routes' = routes, mail' = mail, ops' = ops, ddl' = ddl, online' = online, left' = left,
    }
  }
  // 運用者の希望。閾値・下限・冷却は見ない。経路にない Region と内側のキーがない Region は、理由を残して中止にする。
  action serveOp(r: int, stuck: bool): bool = {
    val reg = regs.get(r)
    val seenNow = if (stuck) { ...seen, stale: 1 } else seen
    val refused = ops.set(r, "aborted")
    all {
      ops.get(r) == "open",
      if (not(routes.contains(r)) or reg.rows < 2 or stuck) all {
        ops' = refused, alarm' = due(auto, wishes, refused, online), auto' = auto, seen' = seenNow,
      } else all {
        mayStart(r),
        auto' = { p: r, phase: "reserved", alive: true, op: true },
        ops' = ops, alarm' = 0,
        seen' = { ...seen, passed: if (ddl == "waiting") 1 else seen.passed, opTries: lower(2, seen.opTries + 1) },
      },
      regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, ddl' = ddl, online' = online, left' = left,
    }
  }

  // ---- アラームの中の調整役 ----

  action autoStep = {
    nondet toLeft = Set(true, false).oneOf()
    nondet cut = 0.to(5).oneOf()
    autoStepWith(toLeft, cut)
  }
  // toLeft は、親の履歴がどちらの子に偏るか。cut は、左の子に入る行の数 (経路の公開の段でだけ意味を持つ)。
  action autoStepWith(toLeft: bool, cut: int): bool = {
    val p = auto.p
    all {
      auto.alive,
      if (auto.phase == "ready") validCut(regs.get(p).rows, cut) else cut == 1,
      if (auto.phase == "reserved" and ddl == "waiting" and fault != "ignoreDdl") all {
        // Drain の前に、待っている DDL に譲る。書き出しを捨てるので、1 回の試行に数える。
        auto' = { ...auto, phase: "aborted" }, wishes' = wishesAfterWaste(true), ops' = opsAfterWaste,
        regs' = regs, routes' = routes, seen' = seenAfterWaste, alarm' = alarm,
      } else if (auto.phase == "reserved") all {
        auto' = { ...auto, phase: "draining" }, regs' = regs.setBy(p, x => { ...x, st: "draining" }),
        seen' = { ...seen, passed: if (ddl == "waiting") 1 else seen.passed },
        wishes' = wishes, ops' = ops, routes' = routes, alarm' = alarm,
      } else if (auto.phase == "draining") all {
        auto' = { ...auto, phase: "frozen" }, regs' = regs.setBy(p, x => { ...x, st: "frozen" }),
        wishes' = wishes, ops' = ops, routes' = routes, seen' = seen, alarm' = alarm,
      } else if (auto.phase == "frozen") all {
        auto' = { ...auto, phase: "ready" },
        regs' = regs, wishes' = wishes, ops' = ops, routes' = routes, seen' = seen, alarm' = alarm,
      } else if (auto.phase == "ready") all {
        // 経路の公開。親の希望を消し、運用者の希望なら結果を確定にする。
        auto' = { ...auto, phase: "committed" }, regs' = committedRegs(regs, p, toLeft, cut),
        routes' = committedRoutes(routes, p), wishes' = committedWishes(p),
        ops' = if (auto.op) ops.set(p, "committed") else ops, seen' = seen, alarm' = alarm,
      } else all { delivered, routes' = routes },
      mail' = mail, ddl' = ddl, online' = online, left' = left,
    }
  }
  // 決定の前の失敗 (R2・RPC の誤りなど)。調整役が自分で中止を決める。親の再開はその次の段。
  action autoFail = all {
    auto.alive, pending(auto), left.fail > 0,
    auto' = { ...auto, phase: "aborted" }, left' = { ...left, fail: left.fail - 1 },
    wishes' = wishesAfterWaste(false), ops' = opsAfterWaste, seen' = seenAfterWaste, alarm' = alarm,
    regs' = regs, routes' = routes, mail' = mail, ddl' = ddl, online' = online,
  }
  // アラームの実行が、どの段でも消える。始める前に置いたアラームが残っているので、もう一度鳴る。
  action crash = all {
    auto.alive, left.crash > 0,
    auto' = { ...auto, alive: false }, left' = { ...left, crash: left.crash - 1 },
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, alarm' = alarm,
    ddl' = ddl, online' = online, seen' = seen,
  }

  // ---- DDL ----

  action ddlArrive = all {
    ddl == "idle", left.ddl > 0,
    ddl' = "waiting", left' = { ...left, ddl: left.ddl - 1 },
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, auto' = auto,
    alarm' = alarm, online' = online, seen' = seen,
  }
  // 予約中の Split があれば断られ、取り直す。進行中のオンライン DDL は、DDL の側が先に終わらせる。
  action ddlAcquire = all {
    ddl == "waiting", not(pending(auto)), online == 0,
    ddl' = "holding",
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, auto' = auto,
    alarm' = alarm, online' = online, left' = left, seen' = seen,
  }
  // 待っていた DDL が諦めた (呼んだ側が消えた)。「DDL が待っている」という印は、取り直しが止まれば消える。
  action ddlAbandon = all {
    ddl == "waiting",
    ddl' = "idle",
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, auto' = auto,
    alarm' = alarm, online' = online, left' = left, seen' = seen,
  }
  action ddlFinish = all {
    ddl == "holding",
    ddl' = "idle", alarm' = armed(auto, wishes, ops, online),
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, auto' = auto,
    online' = online, left' = left, seen' = seen,
  }
  action onlineStart = all {
    online == 0, left.online > 0, ddl != "holding",
    online' = 2, left' = { ...left, online: left.online - 1 },
    alarm' = armed(auto, wishes, ops, 2),
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, auto' = auto,
    ddl' = ddl, seen' = seen,
  }
  // 索引の作成の 1 段。書込を断っている親がある間は届け直しを待つ。Split の予約は妨げにならない。
  action onlineStep = all {
    online > 0, routes.forall(r => regs.get(r).st == "active"),
    online' = online - 1,
    regs' = regs, routes' = routes, mail' = mail, wishes' = wishes, ops' = ops, auto' = auto,
    alarm' = alarm, ddl' = ddl, left' = left, seen' = seen,
  }

  action step = any {
    alarmFire, autoStep, autoFail, crash, tick, thaw,
    ddlArrive, ddlAcquire, ddlAbandon, ddlFinish, onlineStart, onlineStep,
    nondet r = ids.oneOf()
    any { write(r), erase(r), purge(r), wishSend(r), wishArrive(r), opRequest(r), opRepeat(r) },
  }

  // ---- 守ること ----

  // 経路は、どの時点でもキー空間をちょうど 1 度ずつ覆う。Split を始める者は 1 人なので、同じ Region の Split は 2 つにならない。
  pure def weight(r: int): int = if (r == 1) 4 else if (r <= 3) 2 else 1
  val routesExact = and {
    routes.fold(0, (s, r) => s + weight(r)) == 4,
    routes.forall(r => regs.get(r).st != "absent" and regs.get(r).st != "retired"),
  }
  // 希望は、経路にある Region のものだけが残る。分割が済んだ Region と退役した Region の希望は、理由つきで捨てられている。
  val noStaleWish = ids.forall(r => wishes.get(r).st != "none" implies routes.contains(r))
  // アラームは、残っている仕事の最も早い期限より遅くない (希望・運用者の要求・途中の DDL が、遠い予約の陰で眠らない)。
  val alarmOnTime = alarm <= due(auto, wishes, ops, online)
  // 読み書きを断っている Region には、決着していない Split が必ずある。調整役が消えても、断ったまま忘れられない。
  val noOrphanFreeze = routes.forall(r => regs.get(r).st != "active" implies (auto.p == r and auto.phase != "none"))
  // 自分の残した Split は、次のアラームが片付ける。
  val deadSplitRecovered = seen.stale == 0
  val wishSettled = noStaleWish and alarmOnTime and noOrphanFreeze and deadSplitRecovered
  // 1 つの Region が捨てる書き出しは、冷却が明けるまで maxTries 回まで。理由 (失敗・消失・DDL への譲り) に依らず、同じ希望が
  // 何度届いても増えない。
  val noSpin = ids.forall(r => seen.spent.get(r) <= maxTries)
  // 待っている DDL を、Split は追い越さない。DDL が待つのは、既に Drain に入った 1 つの切替の間だけ。
  val ddlNotStarved = seen.passed == 0
  // 運用者の 1 つの希望は 1 度しか試さず、決着した結果は変わらない。
  val operatorOnce = seen.opTries <= 1
  // 生きた行が下限に足りない Region は、自動では分割しない。履歴だけで大きく見える Region が、1 行ずつになるまで割れない。
  val noSplitBelowFloor = not(seen.low)
  // どの子の生きた行も、親より少ない (育つまで)。片方の子が親の全てを持つ分割は、何も減らさずに繰り返される。
  val childrenSmaller = ids.forall(c => {
    val x = regs.get(c)
    (x.st != "absent" and x.born > 0 and not(x.grown)) implies live(x) < x.born
  })
  val noEndlessSplit = noSplitBelowFloor and childrenSmaller
  val safe = routesExact and wishSettled and noSpin and ddlNotStarved and operatorOnce and noEndlessSplit

  // ---- 到達できることの確認 (否定が破れる) ----

  // 調整役が消えた後、アラームが片付け、やり直して、同じ Region の自動の分割を終える。
  val noServedAfterCrash = not(left.crash < 2 and ops.get(1) == "none" and regs.get(1).st == "retired" and auto.phase == "none")
  // DDL が、Drain に入った後の切替を待っている。
  val noDdlWaitsCutover = not(ddl == "waiting" and Set("draining", "frozen", "ready").contains(auto.phase))
  // 運用者の希望が確定する。
  val noOperatorCommit = ops.get(1) != "committed"
  // 運用者の希望が、Region の希望の冷却の間に試され、中止で決着する。
  val noOperatorAbortInCooldown = not(ops.get(1) == "aborted" and wishes.get(1).st == "cool")
  // 閾値を大きく超えた Region の子が、もう一度分割される。
  val noSecondSplit = regs.get(4).st == "absent" and regs.get(6).st == "absent"
  // 試行を使い切って冷却に入り、アラームは冷却が明ける時刻に置かれる。
  val noCooldownAlarm = not(alarm == 2 and ids.exists(r => wishes.get(r).st == "cool"))
  // 索引の作成が続く間に、自動 Split が経路を公開する。
  val noOnlineAcrossSplit = not(online > 0 and auto.phase == "committed")
}

module q3b_split_trigger {
  import trigger(fault = "none", deep = false).*
  action arrive(r: int): bool = wishSend(r).then(wishArrive(r))
  action cutover = autoStep.then(autoStep).then(autoStep).then(autoStep)
  action whole = cutover.then(autoStep)
  // serveWish と serveOp は alarmFire の中の選択。筋書きでは、どの希望を取るかを決めて呼ぶ。
  action fire(r: int): bool = all { alarm == 0, not(auto.alive), auto.phase == "none", serveWish(r, false) }
  action fireOp(r: int): bool = all { alarm == 0, not(auto.alive), auto.phase == "none", serveOp(r, false) }
  action settle = all { alarm == 0, not(auto.alive), auto.phase != "none", recover }
  // 中止を決めて、親を再開する。
  action abortLost = settle.then(autoStep)
  action failAndResume = autoFail.then(autoStep)

  run servedTest = initWith(4, 1, 0).then(arrive(1)).expect(alarm == 0 and wishes.get(1).st == "open")
    .then(fire(1)).then(whole).expect(safe and regs.get(1).st == "retired" and routes == Set(2, 3) and alarm == 3)
    .then(wishSend(2)).fail()
  // どの段で消えても、次のアラームが決着させる。未決定なら親は再開して希望が残り、決定済みなら通知だけを配り直す。
  run crashReservedTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(crash).then(abortLost)
    .expect(safe and regs.get(1).st == "active" and wishes.get(1) == { st: "wait", tries: 1 } and alarm == 1)
    .then(tick).expect(alarm == 0).then(fire(1)).then(whole).expect(safe and routes == Set(2, 3) and not(noServedAfterCrash))
  run crashDrainingTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(autoStep).then(crash)
    .expect(regs.get(1).st == "draining").then(abortLost).expect(safe and regs.get(1).st == "active" and routes == Set(1))
  run crashFrozenTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(autoStep).then(autoStep).then(crash)
    .expect(regs.get(1).st == "frozen").then(abortLost).expect(safe and regs.get(1).st == "active" and routes == Set(1))
  run crashReadyTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(autoStep).then(autoStep).then(autoStep)
    .then(crash).then(abortLost).expect(safe and regs.get(1).st == "active" and routes == Set(1))
  // 中止を決めた直後、親を再開する前にもう一度消えても、試行は 1 つと数えられ、次のアラームは通知だけを配り直す。
  run crashTwiceTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(autoStep).then(crash).then(settle)
    .expect(safe and regs.get(1).st == "draining" and wishes.get(1) == { st: "wait", tries: 1 }).then(crash).then(settle)
    .expect(safe and regs.get(1).st == "active" and wishes.get(1) == { st: "wait", tries: 1 } and seen.spent.get(1) == 1)
  run operatorCrashTwiceTest = initWith(4, 1, 0).then(opRequest(1)).then(fireOp(1)).then(autoStep).then(crash).then(settle)
    .expect(safe and ops.get(1) == "aborted").then(crash).then(settle)
    .expect(safe and ops.get(1) == "aborted" and regs.get(1).st == "active" and alarm == 3)
  run crashCommittedTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(cutover).then(crash)
    .expect(routes == Set(2, 3) and regs.get(1).st == "frozen").then(settle)
    .expect(safe and regs.get(1).st == "retired" and wishes.get(1).st == "none" and alarm == 3)
  // 失敗を重ねると冷却に入り、同じ希望が届いても始めない。アラームは冷却が明ける時刻に置かれ、明ければ MetaDO が数え直してやり直す。
  run giveUpTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(failAndResume).then(tick).then(fire(1)).then(failAndResume)
    .expect(safe and wishes.get(1) == { st: "cool", tries: 2 } and alarm == 2 and not(noCooldownAlarm))
    .then(arrive(1)).expect(wishes.get(1).st == "cool" and alarm == 2).then(fire(1)).fail()
  run thawTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(failAndResume).then(tick).then(fire(1)).then(failAndResume)
    .then(thaw).expect(safe and wishes.get(1) == { st: "open", tries: 0 } and alarm == 0)
    .then(fire(1)).then(whole).expect(safe and routes == Set(2, 3))
  // 冷却の間に別の仕事 (運用者の希望、索引の作成) が来たら、遠くに置いたアラームを前へ動かす。
  run armForwardTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(failAndResume).then(tick).then(fire(1)).then(failAndResume)
    .expect(alarm == 2).then(onlineStart).expect(safe and alarm == 0)
  // 運用者の splitRegion。Region の希望の冷却の間でも試し、確定すれば Region の希望も消える。分割の後に届いた希望と要求は捨てる。
  run operatorTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(failAndResume).then(tick).then(fire(1)).then(failAndResume)
    .then(opRequest(1)).expect(safe and alarm == 0 and ops.get(1) == "open").then(fireOp(1)).then(wishSend(1)).then(whole)
    .expect(safe and not(noOperatorCommit) and wishes.get(1).st == "none" and routes == Set(2, 3) and alarm == 3)
    .then(wishArrive(1)).expect(safe and wishes.get(1).st == "none" and alarm == 3)
  // 運用者の希望は 1 度だけ試す。失敗も、調整役の消失も、DDL への譲りも、理由を残した中止で決着し、Region の希望の試行は使わない。
  run operatorFailsTest = initWith(4, 1, 0).then(opRequest(1)).then(fireOp(1)).then(failAndResume)
    .expect(safe and ops.get(1) == "aborted" and alarm == 3 and seen.spent.get(1) == 0).then(fireOp(1)).fail()
  run operatorCrashTest = initWith(4, 1, 0).then(opRequest(1)).then(fireOp(1)).then(autoStep).then(autoStep).then(crash)
    .then(abortLost).expect(safe and ops.get(1) == "aborted" and regs.get(1).st == "active" and alarm == 3)
  run operatorYieldsTest = initWith(4, 1, 0).then(opRequest(1)).then(fireOp(1)).then(ddlArrive).then(autoStep).then(autoStep)
    .expect(safe and ops.get(1) == "aborted" and auto.phase == "none").then(ddlAcquire).expect(ddl == "holding")
  // 内側のキーがない Region と、もう経路にない Region への要求は、始めずに中止で決着する。
  run operatorNoKeyTest = initWith(1, 4, 0).then(opRequest(1)).then(fireOp(1))
    .expect(safe and ops.get(1) == "aborted" and auto.phase == "none" and alarm == 3)
  run operatorLateTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(whole).then(opRequest(1)).then(fireOp(1))
    .expect(safe and ops.get(1) == "aborted" and routes == Set(2, 3))
  // 1 つの大きい行には内側のキーがない。望まない。
  run fatRowTest = initWith(1, 4, 0).then(wishSend(1)).fail()
  // 望んだ後に行が減り、内側のキーがなくなった。アラームは始めずに捨て、止まる。
  run shrunkTest = initWith(3, 1, 2).then(arrive(1)).then(erase(1)).then(fire(1))
    .expect(safe and wishes.get(1).st == "none" and auto.phase == "none" and alarm == 3).then(wishSend(1)).fail()
  // 履歴だけで閾値を超える Region は望まない。回収で縮めば、物理の大きさも閾値を下回る。
  run historyTest = initWith(2, 1, 2).then(wishSend(1)).fail()
  run purgeTest = initWith(3, 1, 2).then(arrive(1)).then(purge(1)).then(fire(1))
    .expect(safe and wishes.get(1).st == "none" and alarm == 3)
  // 取引の中の DDL が予約を持つ間は始めない。終われば進む。
  run ddlHoldsTest = initWith(4, 1, 0).then(ddlArrive).then(ddlAcquire).then(arrive(1)).then(fire(1)).fail()
  run ddlThenSplitTest = initWith(4, 1, 0).then(ddlArrive).then(ddlAcquire).then(arrive(1)).then(ddlFinish)
    .expect(alarm == 0).then(fire(1)).then(whole).expect(safe and routes == Set(2, 3))
  // DDL が待っている間は始めない (数えない)。待つのをやめれば始める。
  run ddlWaitingTest = initWith(4, 1, 0).then(arrive(1)).then(ddlArrive).then(fire(1)).fail()
  run ddlAbandonTest = initWith(4, 1, 0).then(arrive(1)).then(ddlArrive).then(ddlAbandon).then(fire(1)).then(whole)
    .expect(safe and routes == Set(2, 3) and seen.spent.get(1) == 0)
  // Drain の前に DDL が来たら譲る。書き出しを捨てたので 1 回に数え、DDL が終わってからやり直す。
  run yieldTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(ddlArrive).then(ddlAcquire).fail()
  run yieldCountedTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(ddlArrive).then(autoStep).then(autoStep)
    .expect(safe and auto.phase == "none" and wishes.get(1) == { st: "wait", tries: 1 } and seen.spent.get(1) == 1)
    .then(ddlAcquire).then(tick).then(fire(1)).fail()
  run yieldServedTest = initWith(4, 1, 0).then(arrive(1)).then(fire(1)).then(ddlArrive).then(autoStep).then(ddlAcquire)
    .then(autoStep).then(ddlFinish).then(tick).then(fire(1)).then(whole).expect(safe and routes == Set(2, 3))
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
  action fire(r: int): bool = all { alarm == 0, not(auto.alive), auto.phase == "none", serveWish(r, false) }
  // 半分より偏って分かれた子は、下限を超えていれば、もう一度望む。親より小さいので、いつか下限を下回る。
  run unevenSplitTest = initWith(6, 1, 2).then(arrive(1)).then(fire(1)).then(3.reps(_ => autoStep))
    .then(autoStepWith(true, 5)).then(autoStep).expect(safe and regs.get(2).rows == 5 and regs.get(3).rows == 1)
    .then(arrive(2)).then(fire(2)).then(3.reps(_ => autoStep)).then(autoStepWith(true, 4)).then(autoStep)
    .expect(safe and regs.get(4).rows == 4 and routes == Set(3, 4, 5))
  // 閾値を大きく超えた Region は、子もまだ下限を超えているので、もう一度割れる。孫は望まない。
  run secondSplitTest = initWith(6, 1, 2).then(arrive(1)).then(fire(1)).then(3.reps(_ => autoStep))
    .then(autoStepWith(true, 3)).then(autoStep).expect(safe and regs.get(2).rows == 3 and regs.get(2).junk == 2)
    .then(wishSend(3)).fail()
  run grandchildrenRestTest = initWith(6, 1, 2).then(arrive(1)).then(fire(1)).then(3.reps(_ => autoStep))
    .then(autoStepWith(true, 3)).then(autoStep).then(arrive(2)).then(fire(2)).then(3.reps(_ => autoStep))
    .then(autoStepWith(false, 1)).then(autoStep).expect(safe and not(noSecondSplit) and routes == Set(3, 4, 5))
    .expect(regs.get(5).rows == 2 and regs.get(5).junk == 2).then(wishSend(5)).fail()
}
module q3b_red_rewish_resets_backoff { import trigger(fault = "resetBackoff", deep = false).* }
module q3b_red_yield_not_counted { import trigger(fault = "yieldFree", deep = false).* }
module q3b_red_alarm_ignores_waiting_ddl { import trigger(fault = "ignoreDdl", deep = false).* }
module q3b_red_keep_wish_of_retired { import trigger(fault = "keepRetired", deep = false).* }
module q3b_red_wish_does_not_arm { import trigger(fault = "noArm", deep = false).* }
module q3b_red_alarm_stays_late { import trigger(fault = "lateAlarm", deep = false).* }
module q3b_red_resume_without_recover { import trigger(fault = "noRecover", deep = false).* }
module q3b_red_abort_not_counted { import trigger(fault = "abortUncounted", deep = false).* }
module q3b_red_operator_retries_same_id { import trigger(fault = "opRetry", deep = false).* }
module q3b_red_trigger_on_total_only { import trigger(fault = "totalOnly", deep = false).* }
module q3b_red_border_at_edge { import trigger(fault = "edge", deep = false).* }
