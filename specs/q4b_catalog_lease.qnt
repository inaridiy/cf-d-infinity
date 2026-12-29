// I4 の借用の、Worker (isolate) の側。1 つの isolate で並行する文が、期限付きのカタログをどう借り直すか。
// q4 の Slot は「借りている版」を 1 つの値で表す。ここでは、その値が要求の追い越し・取消・期限切れの中でも MetaDO の
// 記録に覆われることと、借り直しの問い合わせが文の数に比例しないことを確かめる。
module catalogLease {
  const fault: str
  // Region が版を断ることと、借用を期限前に返すこと。両方を同時に入れると状態が 1 億を超えるので、分けて調べる。
  const drops: bool
  const returns: bool
  pure val stmts = Set(1, 2, 3)
  pure val lastEpoch = 3
  pure val maxAsks = 3
  // from は、始めた時までに出ていた問い合わせの数。since は、始めた時に公開されていた版 (照合用)。
  // fresh は必ず新しく尋ねる文 (DDL と、断られた後の束縛のやり直し)。終わった文は state だけを残す。借用を受け取れば
  // "leased"、返事を受け取れば "answered"、その版が since より古ければ "stale"、捨てた版なら "dropped"。
  type Stmt = { state: str, fresh: bool, from: int, since: int }
  pure val idle: Stmt = { state: "idle", fresh: false, from: 0, since: 0 }
  // name は MetaDO に名乗る名義。epoch は MetaDO が処理した時の版で、0 は未処理。
  // late は、返事が届く前に期限が過ぎた印。期限は尋ねる前から測るので、必ず Worker の側が先に気づく。
  type Ask = { by: int, name: int, epoch: int, late: bool, state: str }
  pure val none: Ask = { by: 0, name: 0, epoch: 0, late: false, state: "none" }
  pure val ids = 1.to(maxAsks)

  var epoch: int
  // MetaDO の記録。名義ごとに 1 行で、0 は行がない。
  var leases: int -> int
  var asks: int -> Ask
  // last は出した問い合わせの数、done は返事の届いた最も新しい問い合わせで、answer はその版。overdue は、待つのをやめる印。
  // settled は結末の分かった最も新しい問い合わせ、failed は失敗した最も新しい問い合わせ。name は今の名義、open は、今の名義で
  // 出した問い合わせの返事がまだ届いていない印。floor より前の版は Region が断ると分かっていて、droppedAt は、それを知った時の last。
  var isolate: { held: int, last: int, settled: int, done: int, answer: int, failed: int, floor: int, droppedAt: int,
    overdue: bool, name: int, open: bool }
  // 期限前に返した名義。行を消す要求は、いつ届くか分からない。
  var returned: Set[int]
  var progress: int -> Stmt
  // 到達性と照合のために、待つのをやめた回数を数える。
  var timeouts: int

  action init = all {
    epoch' = 1, leases' = ids.mapBy(_ => 0), asks' = ids.mapBy(_ => none),
    isolate' = { held: 0, last: 0, settled: 0, done: 0, answer: 0, failed: 0, floor: 0, droppedAt: 0, overdue: false, name: 1, open: false },
    returned' = Set(),
    progress' = stmts.mapBy(_ => idle), timeouts' = 0,
  }

  // オンライン DDL の 1 段。1 つ前の版の借用が全て消えてから次を公開する (q4 の advance)。
  action advance = all {
    epoch < lastEpoch, ids.forall(n => leases.get(n) == 0 or leases.get(n) == epoch), epoch' = epoch + 1,
    leases' = leases, asks' = asks, isolate' = isolate, progress' = progress, timeouts' = timeouts, returned' = returned,
  }
  // 手元の期限は尋ねる前から、MetaDO の期限は受けてから測る。だから手元の版が先に切れ、行はその後に消える。
  action expireHeld = all {
    isolate.held > 0, isolate' = { ...isolate, held: 0 },
    epoch' = epoch, leases' = leases, asks' = asks, progress' = progress, timeouts' = timeouts, returned' = returned,
  }
  action expireRow(n: int): bool = all {
    leases.get(n) > 0, not(isolate.held > 0 and isolate.name == n),
    leases' = leases.set(n, 0),
    asks' = asks.keys().mapBy(k => if (asks.get(k).name == n and asks.get(k).epoch > 0) { ...asks.get(k), late: true } else asks.get(k)),
    epoch' = epoch, isolate' = isolate, progress' = progress, timeouts' = timeouts, returned' = returned,
  }

  action start(s: int, fresh: bool): bool = all {
    // 文は区別がないので、番号の順に始める。
    progress.get(s).state == "idle", stmts.filter(t => t < s).forall(t => progress.get(t).state != "idle"),
    progress' = progress.set(s, { ...idle, state: "waiting", fresh: fresh, from: isolate.last, since: epoch }),
    epoch' = epoch, leases' = leases, asks' = asks, isolate' = isolate, timeouts' = timeouts, returned' = returned,
  }
  def finish(s, state) = progress.set(s, { ...idle, state: state })
  // k 番目の問い合わせの答え e を、s に渡す。
  def receive(s, k, e) = finish(s, if (e < progress.get(s).since) "stale" else if (k <= isolate.droppedAt and e < isolate.floor) "dropped" else "answered")
  action takeHeld(s: int): bool = all {
    progress.get(s).state == "waiting", not(progress.get(s).fresh), isolate.held > 0,
    progress' = finish(s, "leased"),
    epoch' = epoch, leases' = leases, asks' = asks, isolate' = isolate, timeouts' = timeouts, returned' = returned,
  }
  // 自分より後に出た問い合わせの返事は、自分で尋ねたのと同じ新しさを持つ。先に出ていたものは、いつ処理されたか分からない。
  // drop より前に尋ねた、捨てた版は渡さない。drop の後に尋ねた答えは、捨てた版でも MetaDO の今の答えなので渡す。
  def usableAt(k, e, s) = k > 0 and (k > progress.get(s).from or (fault == "join" and k == progress.get(s).from)) and
    (fault == "keep" or k > isolate.droppedAt or e >= isolate.floor)
  def usable(s) = usableAt(isolate.done, isolate.answer, s)
  action takeAnswer(s: int): bool = all {
    fault != "herd", progress.get(s).state == "waiting", usable(s),
    progress' = receive(s, isolate.done, isolate.answer),
    epoch' = epoch, leases' = leases, asks' = asks, isolate' = isolate, timeouts' = timeouts, returned' = returned,
  }
  // 尋ねてよいのは、返事を待っている問い合わせが 1 つもないか、待つのをやめたときだけ。
  val awaiting = isolate.last > isolate.settled and not(isolate.overdue)
  // 今の名義の問い合わせに返事が届いていなければ、それはこの後に処理されて行を書き換え得る。名義を替えて、別の行に借りる。
  action ask(s: int): bool = {
    val k = isolate.last + 1
    val name = if (isolate.open and fault != "herd" and fault != "same") k else isolate.name
    all {
      k <= maxAsks, progress.get(s).state == "waiting",
      progress.get(s).fresh or isolate.held == 0, not(usable(s)) or fault == "herd",
      not(awaiting) or fault == "herd" or (fault == "insist" and isolate.failed > progress.get(s).from),
      asks' = asks.set(k, { by: s, name: name, epoch: 0, late: false, state: "flying" }),
      isolate' = { ...isolate, held: 0, last: k, overdue: false, name: name, open: true },
      progress' = progress.set(s, { ...progress.get(s), state: "asking" }),
      epoch' = epoch, leases' = leases, timeouts' = timeouts, returned' = returned,
    }
  }
  // 要求は出した順に届くとは限らない。依頼主が取り消された後にも届く。
  action process(k: int): bool = all {
    Set("flying", "cancelled").contains(asks.get(k).state), asks.get(k).epoch == 0,
    asks' = asks.set(k, if (asks.get(k).state == "cancelled") { ...none, state: "gone" } else { ...asks.get(k), epoch: epoch }),
    leases' = leases.set(asks.get(k).name, epoch),
    epoch' = epoch, isolate' = isolate, progress' = progress, timeouts' = timeouts, returned' = returned,
  }
  // 返事。後から別の問い合わせを出していれば、借用にはしない。尋ねた文も、待っていた文と同じ条件で受け取る。渡せる答えが
  // なければ、待つ文に戻る。
  action answer(k: int): bool = {
    val a = asks.get(k)
    val lease = k == isolate.last and not(a.late) and a.epoch >= isolate.floor
    val newest = if (k > isolate.done) k else isolate.done
    val e = if (k > isolate.done) a.epoch else isolate.answer
    all {
      a.state == "flying", a.epoch > 0,
      asks' = asks.set(k, { ...none, state: "answered" }),
      isolate' = { ...isolate, held: if (lease) a.epoch else isolate.held, done: newest, answer: e,
        settled: if (k > isolate.settled) k else isolate.settled,
        open: if (a.name == isolate.name and k == isolate.last) false else isolate.open },
      progress' = if (usableAt(newest, e, a.by)) receive(a.by, newest, e)
        else progress.set(a.by, { ...progress.get(a.by), state: "waiting" }),
      epoch' = epoch, leases' = leases, timeouts' = timeouts, returned' = returned,
    }
  }
  // 依頼主の要求が取り消される (利用者の切断など)。返事は誰にも届かず、失敗としても現れない。
  action cancel(k: int): bool = all {
    asks.get(k).state == "flying",
    asks' = asks.set(k, if (asks.get(k).epoch > 0) { ...none, state: "gone" } else { ...asks.get(k), state: "cancelled" }),
    progress' = finish(asks.get(k).by, "cancelled"),
    epoch' = epoch, leases' = leases, isolate' = isolate, timeouts' = timeouts, returned' = returned,
  }
  // 尋ねた文が失敗する。MetaDO で処理された後かもしれない。失敗は分け合わず、待っている文の 1 つが次に尋ねる。
  action refuse(k: int): bool = all {
    asks.get(k).state == "flying",
    asks' = asks.set(k, if (asks.get(k).epoch > 0) { ...none, state: "gone" } else { ...asks.get(k), state: "cancelled" }),
    isolate' = { ...isolate, failed: if (k > isolate.failed) k else isolate.failed, settled: if (k > isolate.settled) k else isolate.settled },
    progress' = finish(asks.get(k).by, "failed"),
    epoch' = epoch, leases' = leases, timeouts' = timeouts, returned' = returned,
  }
  // 失敗だけを見続けた文は、尋ねずに終わる。MetaDO が断り続けている時に、待っていた全員が尋ねないため。
  action abandon(s: int): bool = all {
    progress.get(s).state == "waiting", isolate.failed > progress.get(s).from, not(usable(s)),
    progress' = finish(s, "failed"),
    epoch' = epoch, leases' = leases, asks' = asks, isolate' = isolate, timeouts' = timeouts, returned' = returned,
  }
  // Region が、e より前の版を断った。適用が公開より先に進んでいれば、e は公開中の版より 1 つ新しい。1 度だけ起こす。
  action drop(e: int): bool = all {
    drops, Set(epoch, epoch + 1).contains(e), e <= lastEpoch, isolate.floor == 0,
    isolate' = { ...isolate, floor: e, droppedAt: isolate.last, held: if (isolate.held < e) 0 else isolate.held },
    epoch' = epoch, leases' = leases, asks' = asks, progress' = progress, timeouts' = timeouts, returned' = returned,
  }
  // 借用を期限前に返す。名義を替え、飛んでいる問い合わせを待つのをやめる。
  action expireEarly = all {
    returns, isolate.last > 0, isolate.last < maxAsks, returned == Set(),
    isolate' = if (fault == "return") { ...isolate, held: 0 }
      else { ...isolate, held: 0, last: isolate.last + 1, settled: isolate.last + 1, overdue: false, name: isolate.last + 1, open: false },
    returned' = Set(isolate.name), timeouts' = timeouts + 1,
    epoch' = epoch, leases' = leases, asks' = asks, progress' = progress,
  }
  action removeRow(n: int): bool = all {
    returned.contains(n), leases' = leases.set(n, 0), returned' = Set(0),
    epoch' = epoch, asks' = asks, isolate' = isolate, progress' = progress, timeouts' = timeouts,
  }
  // 返事が遅い。取り消されたのか、遅いだけなのかは区別できない。
  action giveUp = all {
    awaiting, fault != "forever", isolate' = { ...isolate, overdue: true }, timeouts' = timeouts + 1, returned' = returned,
    epoch' = epoch, leases' = leases, asks' = asks, progress' = progress,
  }

  // 文・問い合わせ・行に関わる動きを分けて選ぶ。1 つにまとめて選ぶと、同じ遷移を何度も作って探索が遅くなる。
  action step = any {
    advance, expireHeld, giveUp, expireEarly,
    { nondet s = stmts.oneOf() any { start(s, true), start(s, false), takeHeld(s), takeAnswer(s), ask(s), abandon(s) } },
    { nondet k = ids.oneOf() any { expireRow(k), process(k), answer(k), cancel(k), refuse(k), drop(k), removeRow(k) } },
  }

  // 借用として配る版は、いつでも公開中の版かその 1 つ前だけ (q4 の f1WindowSafe が Worker に求める条件)。
  val leaseCovered = isolate.held == 0 or isolate.held >= epoch - 1
  // 借用でない版は、文を始めた時に公開されていた版より古くない。
  val answersFresh = stmts.forall(s => progress.get(s).state != "stale")
  // 捨てた版は、drop の前に尋ねた答えとしては、誰にも渡さない。
  val droppedUnseen = stmts.forall(s => progress.get(s).state != "dropped") and (isolate.held == 0 or isolate.held >= isolate.floor)
  // 返事の届いていない問い合わせは、待つのをやめた回数 + 1 まで。文の数には比例しない。
  val asksBounded = ids.filter(k => asks.get(k).state == "flying").size() <= timeouts + 1
  // 待っている文は、必ず先へ進める。誰かの返事が飛んでいるか、待つのをやめて自分で尋ねられる。
  val noStall = stmts.exists(s => progress.get(s).state == "waiting") implies or {
    not(awaiting), fault != "forever", asks.get(isolate.last).state == "flying",
  }
  val safe = leaseCovered and answersFresh and droppedUnseen and asksBounded and noStall

  // 到達性。取消された問い合わせを引き継いだ文が借用を得て、別の文がそれを使う。
  val noTakeover = not(and {
    isolate.held > 0, timeouts > 0, ids.exists(k => asks.get(k).state == "gone"),
    stmts.exists(s => progress.get(s).state == "leased"),
  })
  // 1 つの返事を、借用にならなくても (期限が先に過ぎた)、待っていた文が使う。
  val noSharedAnswer = not(and {
    isolate.last == 1, isolate.held == 0, stmts.filter(s => progress.get(s).state == "answered").size() >= 2,
  })
}

module q4b_catalog_lease {
  import catalogLease(fault = "none", drops = true, returns = false).*
  // 尋ねた文が取り消された。待っていた文が、名義を替えて尋ね直す。先の問い合わせが後から処理されても、借用は覆われたまま。
  run takeoverTest = init.then(start(1, false)).then(ask(1)).then(start(2, false)).then(cancel(1)).then(giveUp).then(ask(2))
    .then(process(2)).then(advance).then(process(1)).then(answer(2)).expect(safe and isolate.held == 1)
    .then(start(3, false)).then(takeHeld(3)).expect(safe and not(noTakeover) and leases.get(2) == 1)
  // 尋ねた文が、MetaDO で処理された後に失敗した。待っていた文は、返事のない名義を替えて 1 つずつ尋ねる。
  run failureTest = init.then(start(1, false)).then(ask(1)).then(start(2, false)).then(start(3, false)).then(process(1))
    .then(refuse(1)).then(ask(2)).expect(awaiting and asksBounded).then(process(2)).then(answer(2)).then(takeHeld(3))
    .expect(safe and isolate.name == 2 and progress.get(1).state == "failed")
  // 返事が借用の期限より遅れても、待っていた文はその返事で進む。
  run slowMetaTest = init.then(start(1, false)).then(start(2, false)).then(ask(1)).then(process(1)).then(expireRow(1))
    .then(answer(1)).then(takeAnswer(2)).expect(safe and not(noSharedAnswer) and isolate.held == 0)
}
module q4b_early_return { import catalogLease(fault = "none", drops = false, returns = true).* }
module q4b_red_every_statement_asks { import catalogLease(fault = "herd", drops = true, returns = false).* }
module q4b_red_takeover_keeps_name { import catalogLease(fault = "same", drops = true, returns = false).* }
module q4b_red_join_earlier_ask { import catalogLease(fault = "join", drops = true, returns = false).* }
module q4b_red_wait_forever { import catalogLease(fault = "forever", drops = true, returns = false).* }
module q4b_red_ask_after_failures { import catalogLease(fault = "insist", drops = true, returns = false).* }
module q4b_red_keep_dropped_answer { import catalogLease(fault = "keep", drops = true, returns = false).* }
module q4b_red_expire_keeps_ask { import catalogLease(fault = "return", drops = false, returns = true).* }
