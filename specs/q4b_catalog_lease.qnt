// I4 の借用の、Worker (isolate) の側。1 つの isolate で並行する文が、期限付きのカタログをどう借り直すか。
// q4 の Slot は「借りている版」を 1 つの値で表す。ここでは、その値が要求の追い越し・取消・期限切れの中でも MetaDO の
// 記録に覆われることと、借り直しの問い合わせが文の数に比例しないことを確かめる。
module catalogLease {
  const fault: str
  pure val stmts = Set(1, 2, 3)
  pure val lastEpoch = 3
  pure val maxAsks = 3
  // from は、始めた時までに出ていた問い合わせの数。since は、始めた時に公開されていた版 (照合用)。
  // fresh は必ず新しく尋ねる文 (DDL と、断られた後の束縛のやり直し)。終わった文は state だけを残す。借用を受け取れば
  // "leased"、返事を受け取れば "answered"、その版が since より古ければ "stale"。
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
  // failed は、失敗した最も新しい問い合わせ。name は今の名義、open は、今の名義で出した問い合わせの返事がまだ届いていない印。
  var isolate: { held: int, last: int, done: int, answer: int, failed: int, overdue: bool, name: int, open: bool }
  var progress: int -> Stmt
  // 到達性と照合のために、待つのをやめた回数を数える。
  var timeouts: int

  action init = all {
    epoch' = 1, leases' = ids.mapBy(_ => 0), asks' = ids.mapBy(_ => none),
    isolate' = { held: 0, last: 0, done: 0, answer: 0, failed: 0, overdue: false, name: 1, open: false },
    progress' = stmts.mapBy(_ => idle), timeouts' = 0,
  }

  // オンライン DDL の 1 段。1 つ前の版の借用が全て消えてから次を公開する (q4 の advance)。
  action advance = all {
    epoch < lastEpoch, ids.forall(n => leases.get(n) == 0 or leases.get(n) == epoch), epoch' = epoch + 1,
    leases' = leases, asks' = asks, isolate' = isolate, progress' = progress, timeouts' = timeouts,
  }
  // 手元の期限は尋ねる前から、MetaDO の期限は受けてから測る。だから手元の版が先に切れ、行はその後に消える。
  action expireHeld = all {
    isolate.held > 0, isolate' = { ...isolate, held: 0 },
    epoch' = epoch, leases' = leases, asks' = asks, progress' = progress, timeouts' = timeouts,
  }
  action expireRow(n: int): bool = all {
    leases.get(n) > 0, not(isolate.held > 0 and isolate.name == n),
    leases' = leases.set(n, 0),
    asks' = asks.keys().mapBy(k => if (asks.get(k).name == n and asks.get(k).epoch > 0) { ...asks.get(k), late: true } else asks.get(k)),
    epoch' = epoch, isolate' = isolate, progress' = progress, timeouts' = timeouts,
  }

  action start(s: int, fresh: bool): bool = all {
    progress.get(s).state == "idle",
    progress' = progress.set(s, { ...idle, state: "waiting", fresh: fresh, from: isolate.last, since: epoch }),
    epoch' = epoch, leases' = leases, asks' = asks, isolate' = isolate, timeouts' = timeouts,
  }
  def finish(s, state) = progress.set(s, { ...idle, state: state })
  def receive(s, e) = finish(s, if (e >= progress.get(s).since) "answered" else "stale")
  action takeHeld(s: int): bool = all {
    progress.get(s).state == "waiting", not(progress.get(s).fresh), isolate.held > 0,
    progress' = finish(s, "leased"),
    epoch' = epoch, leases' = leases, asks' = asks, isolate' = isolate, timeouts' = timeouts,
  }
  // 自分より後に出た問い合わせの返事は、自分で尋ねたのと同じ新しさを持つ。先に出ていたものは、いつ処理されたか分からない。
  def usable(s) = isolate.done > 0 and
    (isolate.done > progress.get(s).from or (fault == "join" and isolate.done == progress.get(s).from))
  action takeAnswer(s: int): bool = all {
    fault != "herd", progress.get(s).state == "waiting", usable(s),
    progress' = receive(s, isolate.answer),
    epoch' = epoch, leases' = leases, asks' = asks, isolate' = isolate, timeouts' = timeouts,
  }
  // 尋ねてよいのは、返事を待っている問い合わせが 1 つもないか、待つのをやめたときだけ。
  val awaiting = isolate.last > isolate.done and isolate.last > isolate.failed and not(isolate.overdue)
  // 今の名義の問い合わせに返事が届いていなければ、それはこの後に処理されて行を書き換え得る。名義を替えて、別の行に借りる。
  action ask(s: int): bool = {
    val k = isolate.last + 1
    val name = if (isolate.open and fault != "herd" and fault != "same") k else isolate.name
    all {
      k <= maxAsks, progress.get(s).state == "waiting",
      progress.get(s).fresh or isolate.held == 0, not(usable(s)) or fault == "herd",
      not(awaiting) or fault == "herd",
      asks' = asks.set(k, { by: s, name: name, epoch: 0, late: false, state: "flying" }),
      isolate' = { ...isolate, held: 0, last: k, overdue: false, name: name, open: true },
      progress' = progress.set(s, { ...progress.get(s), state: "asking" }),
      epoch' = epoch, leases' = leases, timeouts' = timeouts,
    }
  }
  // 要求は出した順に届くとは限らない。依頼主が取り消された後にも届く。
  action process(k: int): bool = all {
    Set("flying", "cancelled").contains(asks.get(k).state), asks.get(k).epoch == 0,
    asks' = asks.set(k, if (asks.get(k).state == "cancelled") { ...none, state: "gone" } else { ...asks.get(k), epoch: epoch }),
    leases' = leases.set(asks.get(k).name, epoch),
    epoch' = epoch, isolate' = isolate, progress' = progress, timeouts' = timeouts,
  }
  // 返事。後から別の問い合わせを出していれば、借用にはしない。
  action answer(k: int): bool = {
    val a = asks.get(k)
    val lease = k == isolate.last and not(a.late)
    all {
      a.state == "flying", a.epoch > 0,
      asks' = asks.set(k, { ...none, state: "answered" }),
      isolate' = { ...isolate, held: if (lease) a.epoch else isolate.held, done: if (k > isolate.done) k else isolate.done,
        answer: if (k > isolate.done) a.epoch else isolate.answer, open: if (a.name == isolate.name and k == isolate.last) false else isolate.open },
      progress' = receive(a.by, a.epoch),
      epoch' = epoch, leases' = leases, timeouts' = timeouts,
    }
  }
  // 依頼主の要求が取り消される (利用者の切断など)。返事は誰にも届かず、失敗としても現れない。
  action cancel(k: int): bool = all {
    asks.get(k).state == "flying",
    asks' = asks.set(k, if (asks.get(k).epoch > 0) { ...none, state: "gone" } else { ...asks.get(k), state: "cancelled" }),
    progress' = finish(asks.get(k).by, "cancelled"),
    epoch' = epoch, leases' = leases, isolate' = isolate, timeouts' = timeouts,
  }
  // 尋ねた文が失敗する。MetaDO で処理された後かもしれない。失敗は分け合わず、待っている文の 1 つが次に尋ねる。
  action refuse(k: int): bool = all {
    asks.get(k).state == "flying",
    asks' = asks.set(k, if (asks.get(k).epoch > 0) { ...none, state: "gone" } else { ...asks.get(k), state: "cancelled" }),
    isolate' = { ...isolate, failed: if (k > isolate.failed) k else isolate.failed },
    progress' = finish(asks.get(k).by, "failed"),
    epoch' = epoch, leases' = leases, timeouts' = timeouts,
  }
  // 返事が遅い。取り消されたのか、遅いだけなのかは区別できない。失敗だけを見続けた文が、順番を待たずに尋ねるのもこれに含める。
  action giveUp = all {
    awaiting, fault != "forever", isolate' = { ...isolate, overdue: true }, timeouts' = timeouts + 1,
    epoch' = epoch, leases' = leases, asks' = asks, progress' = progress,
  }

  action step = {
    nondet s = stmts.oneOf()
    nondet k = ids.oneOf()
    nondet fresh = Set(true, false).oneOf()
    any { advance, expireHeld, expireRow(k), start(s, fresh), takeHeld(s), takeAnswer(s), ask(s), process(k), answer(k), cancel(k), refuse(k), giveUp }
  }

  // 借用として配る版は、いつでも公開中の版かその 1 つ前だけ (q4 の f1WindowSafe が Worker に求める条件)。
  val leaseCovered = isolate.held == 0 or isolate.held >= epoch - 1
  // 借用でない版は、文を始めた時に公開されていた版より古くない。
  val answersFresh = stmts.forall(s => progress.get(s).state != "stale")
  // 返事の届いていない問い合わせは、待つのをやめた回数 + 1 まで。文の数には比例しない。
  val asksBounded = ids.filter(k => asks.get(k).state == "flying").size() <= timeouts + 1
  // 待っている文は、必ず先へ進める。誰かの返事が飛んでいるか、待つのをやめて自分で尋ねられる。
  val noStall = stmts.exists(s => progress.get(s).state == "waiting") implies or {
    not(awaiting), fault != "forever", asks.get(isolate.last).state == "flying",
  }
  val safe = leaseCovered and answersFresh and asksBounded and noStall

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
  import catalogLease(fault = "none").*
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
module q4b_red_every_statement_asks { import catalogLease(fault = "herd").* }
module q4b_red_takeover_keeps_name { import catalogLease(fault = "same").* }
module q4b_red_join_earlier_ask { import catalogLease(fault = "join").* }
module q4b_red_wait_forever { import catalogLease(fault = "forever").* }
