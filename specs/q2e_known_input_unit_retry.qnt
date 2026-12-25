// Q2e: 入力が全て手元にある仕事 (単位) のやり直し (不変条件 I2)。
//
// 目的:
//   D1 の batch、libSQL の batch、BEGIN から COMMIT までを含む 1 つの文面、自動確定の 1 文は、終わるまで利用者に何も見せない。
//   確定していないと分かる失敗 (競合・古い版) なら、始めからやり直してよい。競合したキーは覚え、次の回は始めに昇順で
//   揮発ロックを取る (Q2d)。このモデルは、Q2d の上に乗る「やり直し」だけを扱う。
//
// Q2d に任せるもの: 待機列の FIFO・TTL・満杯・Split による解放。ここではロックを「取れる」か「取れずに進む」(skipLock) の
// どちらかとし、取れずに進んだ回数だけを数える。
//
// 検証する性質:
//   - exactlyOnce: 成功と答えた単位はちょうど 1 回、BUSY と答えた単位は 0 回、成否不明と答えた単位は高々 1 回、適用されている。
//   - counterExact: カウンタの値が、適用された増分の数と一致する (前の回の読取から作った書込を送り直さない)。
//   - connectionFresh: 適用された回が見た接続の状態 (last_insert_rowid・changes) は、単位の始まる前のものである。
//   - boundedConflicts: 競合の回数は「競合したことのあるキーの数 + ロックなしの書き手の確定数 + 自分がロックなしで進んだ数」を
//     超えない。ロックを取る書き手がいくつ並んでも、そのせいで繰り返し負けることはない。
//   - noDeadlock: 覚えたキーが増えても、取得は昇順なので待機に閉路がない。
// 途中の結果が残るオンライン DDL は、下の q2e_online_ddl_retry で扱う。

module q2e_known_input_unit_retry {
  type Unit = {
    phase: str,          // "idle" | "locking" | "running" | "conflicted" | "ok" | "busy" | "unknown"
    keys: Set[int],      // この単位が読んで書くキー
    learnt: Set[int],    // 始めに取るロック
    held: Set[int],
    everHit: Set[int],   // 競合したことのあるキー (照合用)
    readTs: int,
    seen: int -> int,    // 読んだ値
    conn: int,           // 接続の last_insert_rowid。0 は単位の始まる前の値
    connSeen: int,       // 今の回の最初の文が見た conn
    appliedConn: int,    // 適用された回の connSeen
    attempts: int,
    conflicts: int,
    skips: int,
    applied: int,
  }

  const BUG_RETRY_UNKNOWN: bool       // 成否の分からない COMMIT をやり直す
  const BUG_FORGET_LEARNT: bool       // 覚えたキーを、最後の競合のもので置き換える
  const BUG_REUSE_READS: bool         // 前の回の読取から作った書込を、新しい時刻で送り直す
  const BUG_KEEP_CONNECTION: bool     // 接続の状態を戻さずにやり直す
  const BUG_UNORDERED: bool           // 覚えたキーを昇順でなく取る

  pure val UNITS: Set[str] = Set("U1", "U2")
  pure val KEYS: Set[int] = Set(1, 2)
  pure val MAX_ATTEMPTS: int = 3
  pure val MAX_ENV: int = 2           // ほかの書き手の確定の数 (状態数を抑えるための上限)

  var ts: int
  var lastCommit: int -> int
  var value: int -> int
  var holder: int -> str
  var units: str -> Unit
  var envCommits: int                 // ロックを取ってから書く、ほかの書き手の確定
  var unlockedCommits: int            // ロックなしの確定
  var envAdds: int -> int
  var retriedOk: bool

  pure def minOf(s: Set[int]): int = s.fold(99, (a, b) => if (b < a) b else a)
  pure def maxOf(s: Set[int]): int = s.fold(0, (a, b) => if (b > a) b else a)
  pure def nextKey(t: str, s: Set[int]): int = if (BUG_UNORDERED and t == "U2") maxOf(s) else minOf(s)

  pure val idle: Unit = {
    phase: "idle", keys: Set(), learnt: Set(), held: Set(), everHit: Set(), readTs: 0, seen: KEYS.mapBy(_ => 0),
    conn: 0, connSeen: 0, appliedConn: 0, attempts: 0, conflicts: 0, skips: 0, applied: 0,
  }

  action init = all {
    ts' = 0,
    lastCommit' = KEYS.mapBy(_ => 0),
    value' = KEYS.mapBy(_ => 0),
    holder' = KEYS.mapBy(_ => ""),
    units' = UNITS.mapBy(_ => idle),
    envCommits' = 0,
    unlockedCommits' = 0,
    envAdds' = KEYS.mapBy(_ => 0),
    retriedOk' = false,
  }

  action keepDb = all { ts' = ts, lastCommit' = lastCommit, value' = value }
  action keepEnv = all { envCommits' = envCommits, envAdds' = envAdds }

  // hot は、同じ Worker がほかの文から既に覚えているホットキー。
  // 終わった単位は、照合に要る欄だけを残す (状態数を抑えるため)。
  pure def ended(st: Unit, phase: str, applied: int, appliedConn: int): Unit =
    { ...idle, phase: phase, keys: st.keys, applied: applied, appliedConn: appliedConn }

  action begin(u: str, ks: Set[int], hot: Set[int]): bool = all {
    units.get(u).phase == "idle",
    units' = units.set(u, { ...idle, phase: "locking", keys: ks, learnt: hot.intersect(ks), attempts: 1 }),
    holder' = holder, unlockedCommits' = unlockedCommits, retriedOk' = retriedOk, keepDb, keepEnv,
  }

  action acquire(u: str): bool = {
    val st = units.get(u)
    val todo = st.learnt.exclude(st.held)
    all {
      st.phase == "locking",
      todo != Set(),
      holder.get(nextKey(u, todo)) == "",
      holder' = holder.set(nextKey(u, todo), u),
      units' = units.set(u, { ...st, held: st.held.union(Set(nextKey(u, todo))) }),
      unlockedCommits' = unlockedCommits, retriedOk' = retriedOk, keepDb, keepEnv,
    }
  }

  // 1 回分の実行。読んだ値から書込を作り、行を入れて接続の状態を変える。
  pure def attempt(st: Unit, curTs: int, cur: int -> int, skipped: bool): Unit = {
    ...st,
    phase: "running",
    readTs: curTs,
    seen: if (BUG_REUSE_READS and st.attempts > 1) st.seen else cur,
    connSeen: st.conn,
    conn: st.attempts,
    skips: if (skipped) st.skips + 1 else st.skips,
  }
  action start(u: str): bool = {
    val st = units.get(u)
    all {
      st.phase == "locking",
      st.learnt.subseteq(st.held),
      units' = units.set(u, attempt(st, ts, value, false)),
      holder' = holder, unlockedCommits' = unlockedCommits, retriedOk' = retriedOk, keepDb, keepEnv,
    }
  }
  // 待機列の満杯・TTL・Split で、ロックを取れずに (または失って) 進む (Q2d のフォールバック)。
  action skipLock(u: str): bool = {
    val st = units.get(u)
    all {
      st.phase == "locking",
      not(st.learnt.subseteq(st.held)),
      units' = units.set(u, { ...attempt(st, ts, value, true), held: Set() }),
      holder' = KEYS.mapBy(k => if (holder.get(k) == u) "" else holder.get(k)),
      unlockedCommits' = unlockedCommits, retriedOk' = retriedOk, keepDb, keepEnv,
    }
  }

  // 確定の検証。通れば適用し、返事が届けば成功、失われれば成否不明になる。
  action commit(u: str, hit: int, lost: bool): bool = {
    val st = units.get(u)
    val changed = st.keys.filter(k => lastCommit.get(k) > st.readTs)
    val freed = KEYS.mapBy(k => if (holder.get(k) == u) "" else holder.get(k))
    all {
      st.phase == "running",
      holder' = freed,
      keepEnv,
      if (changed != Set()) all {
        changed.contains(hit),
        not(lost),
        units' = units.set(u, {
          ...st,
          phase: "conflicted",
          held: Set(),
          learnt: if (BUG_FORGET_LEARNT) Set(hit) else st.learnt.union(Set(hit)),
          everHit: st.everHit.union(Set(hit)),
          conflicts: st.conflicts + 1,
          readTs: 0,
          connSeen: 0,
          seen: if (BUG_REUSE_READS) st.seen else idle.seen,
        }),
        unlockedCommits' = unlockedCommits,
        retriedOk' = retriedOk,
        keepDb,
      } else all {
        hit == minOf(st.keys),
        ts' = ts + 1,
        lastCommit' = KEYS.mapBy(k => if (st.keys.contains(k)) ts + 1 else lastCommit.get(k)),
        value' = KEYS.mapBy(k => if (st.keys.contains(k)) st.seen.get(k) + 1 else value.get(k)),
        units' = units.set(u, ended(st, if (lost) "unknown" else "ok", st.applied + 1, st.connSeen)),
        unlockedCommits' = if (st.keys.subseteq(st.held)) unlockedCommits else unlockedCommits + 1,
        retriedOk' = (retriedOk or (st.attempts > 1 and not(lost))),
      },
    }
  }
  // COMMIT が届く前に返事だけが失われた (適用されていないが、利用者には分からない)。
  action loseCommit(u: str): bool = {
    val st = units.get(u)
    all {
      st.phase == "running",
      units' = units.set(u, ended(st, "unknown", st.applied, 0)),
      holder' = KEYS.mapBy(k => if (holder.get(k) == u) "" else holder.get(k)),
      unlockedCommits' = unlockedCommits, retriedOk' = retriedOk, keepDb, keepEnv,
    }
  }

  action retry(u: str): bool = {
    val st = units.get(u)
    all {
      st.phase == "conflicted" or (BUG_RETRY_UNKNOWN and st.phase == "unknown"),
      units' = units.set(u,
        if (st.attempts >= MAX_ATTEMPTS) ended(st, "busy", st.applied, 0)
        else { ...st, phase: "locking", attempts: st.attempts + 1, conn: if (BUG_KEEP_CONNECTION) st.conn else 0 }),
      holder' = holder, unlockedCommits' = unlockedCommits, retriedOk' = retriedOk, keepDb, keepEnv,
    }
  }

  // ほかの書き手 (いくつでもよい)。ロックを取る者は、誰も持っていないキーにだけ書く。
  action envWrite(k: int, locked: bool): bool = all {
    envCommits < MAX_ENV,
    locked implies holder.get(k) == "",
    ts' = ts + 1,
    lastCommit' = lastCommit.set(k, ts + 1),
    value' = value.set(k, value.get(k) + 1),
    envAdds' = envAdds.set(k, envAdds.get(k) + 1),
    envCommits' = envCommits + 1,
    unlockedCommits' = if (locked) unlockedCommits else unlockedCommits + 1,
    units' = units, holder' = holder, retriedOk' = retriedOk,
  }

  action step = any {
    nondet u = UNITS.oneOf()
    nondet ks = Set(Set(1), Set(1, 2)).oneOf()
    nondet hot = Set(Set(), ks).oneOf()
    nondet hit = KEYS.oneOf()
    nondet lost = Set(true, false).oneOf()
    any { begin(u, ks, hot), acquire(u), start(u), skipLock(u), commit(u, hit, lost), loseCommit(u), retry(u) },
    nondet k = KEYS.oneOf()
    nondet locked = Set(true, false).oneOf()
    envWrite(k, locked),
  }

  // ---- 不変条件 ----

  val exactlyOnce: bool = UNITS.forall(u => {
    val st = units.get(u)
    and {
      st.applied <= 1,
      st.phase == "ok" implies st.applied == 1,
      st.phase == "busy" implies st.applied == 0,
    }
  })
  val counterExact: bool = KEYS.forall(k =>
    value.get(k) == envAdds.get(k) + UNITS.fold(0, (n, u) => if (units.get(u).keys.contains(k)) n + units.get(u).applied else n)
  )
  val connectionFresh: bool = UNITS.forall(u => units.get(u).appliedConn == 0)
  val boundedConflicts: bool = UNITS.forall(u => {
    val st = units.get(u)
    st.conflicts <= st.everHit.size() + unlockedCommits + st.skips
  })
  pure def waits(st: Unit, u: str, h: int -> str, v: str): bool = {
    val todo = st.learnt.exclude(st.held)
    st.phase == "locking" and todo != Set() and h.get(nextKey(u, todo)) == v
  }
  val noDeadlock: bool = not(waits(units.get("U1"), "U1", holder, "U2") and waits(units.get("U2"), "U2", holder, "U1"))
  val locksReleased: bool = KEYS.forall(k => holder.get(k) != "" implies {
    val st = units.get(holder.get(k))
    st.held.contains(k) and (st.phase == "locking" or st.phase == "running")
  })

  val inv: bool = and {
    exactlyOnce, counterExact, connectionFresh, boundedConflicts, noDeadlock, locksReleased,
  }

  // 到達確認 witness。
  val noRetrySuccess: bool = not(retriedOk)
  val noUnknownApplied: bool = UNITS.forall(u => not(units.get(u).phase == "unknown" and units.get(u).applied == 1))
}

module q2e_green {
  import q2e_known_input_unit_retry(
    BUG_RETRY_UNKNOWN = false, BUG_FORGET_LEARNT = false, BUG_REUSE_READS = false,
    BUG_KEEP_CONNECTION = false, BUG_UNORDERED = false
  ).*

  // 1 つ目のキーで負け、次に 2 つ目のキーで負けた単位は、3 回目に両方のロックを昇順に取って確定する。
  run learnBothKeysTest =
    init
      .then(begin("U1", Set(1, 2), Set()))
      .then(start("U1"))
      .then(envWrite(1, true))
      .then(commit("U1", 1, false))
      .then(retry("U1"))
      .then(acquire("U1"))
      .then(start("U1"))
      .then(envWrite(2, true))
      .then(commit("U1", 2, false))
      .then(retry("U1"))
      .then(acquire("U1"))
      .then(acquire("U1"))
      .then(start("U1"))
      .then(commit("U1", 1, false))
      .expect(and { inv, units.get("U1").phase == "ok", units.get("U1").applied == 1, value.get(1) == 2, value.get(2) == 2 })
}

module q2e_red_retry_unknown {
  import q2e_known_input_unit_retry(
    BUG_RETRY_UNKNOWN = true, BUG_FORGET_LEARNT = false, BUG_REUSE_READS = false,
    BUG_KEEP_CONNECTION = false, BUG_UNORDERED = false
  ).*
}

module q2e_red_forget_learnt_keys {
  import q2e_known_input_unit_retry(
    BUG_RETRY_UNKNOWN = false, BUG_FORGET_LEARNT = true, BUG_REUSE_READS = false,
    BUG_KEEP_CONNECTION = false, BUG_UNORDERED = false
  ).*
}

module q2e_red_reuse_reads {
  import q2e_known_input_unit_retry(
    BUG_RETRY_UNKNOWN = false, BUG_FORGET_LEARNT = false, BUG_REUSE_READS = true,
    BUG_KEEP_CONNECTION = false, BUG_UNORDERED = false
  ).*
}

module q2e_red_keep_connection_state {
  import q2e_known_input_unit_retry(
    BUG_RETRY_UNKNOWN = false, BUG_FORGET_LEARNT = false, BUG_REUSE_READS = false,
    BUG_KEEP_CONNECTION = true, BUG_UNORDERED = false
  ).*
}

module q2e_red_unordered_acquire {
  import q2e_known_input_unit_retry(
    BUG_RETRY_UNKNOWN = false, BUG_FORGET_LEARNT = false, BUG_REUSE_READS = false,
    BUG_KEEP_CONNECTION = false, BUG_UNORDERED = true
  ).*
}

// オンライン DDL の単位。途中の段階は MetaDO に残り、誰でも続きを進められる (Q4)。やり直しが同じ番号を使えば、自分の作った
// ものを「既にある」と断られず (jobExact)、2 度作ることもない。
module q2e_online_ddl_retry {
  type Job = { phase: str, id: int, attempts: int, applied: int }
  type Slot = { id: int, done: bool }

  const BUG_FRESH_JOB_ID: bool        // DDL をやり直すたびに新しい番号を付ける
  pure val MAX_ATTEMPTS: int = 3

  var job: Job                        // DDL を実行する単位
  var slot: Slot                      // MetaDO の、最後のオンライン DDL (id 0 はまだない)

  action init = all {
    job' = { phase: "idle", id: 0, attempts: 0, applied: 0 },
    slot' = { id: 0, done: false },
  }
  action ddlStart: bool = all {
    job.phase == "idle" or job.phase == "conflicted",
    job.attempts < MAX_ATTEMPTS,
    val id = if (BUG_FRESH_JOB_ID) job.attempts + 1 else 1
    if (slot.id == 0) all {
      slot' = { id: id, done: false },
      job' = { phase: "running", id: id, attempts: job.attempts + 1, applied: job.applied + 1 },
    } else if (slot.id == id or not(slot.done)) all {
      // 自分の番号か、同じ内容の残ったジョブなら、続きを進めてその結果を自分のものとする。
      slot' = slot,
      job' = { ...job, phase: "running", id: slot.id, attempts: job.attempts + 1 },
    } else all {
      // 名前は既に使われている。
      slot' = slot,
      job' = { ...job, phase: "exists", attempts: job.attempts + 1 },
    },
  }
  // 段階の途中の競合 (生きた取引・Split・古い版の借用)。ジョブは残る。
  action ddlFail: bool = all { job.phase == "running", job' = { ...job, phase: "conflicted" }, slot' = slot }
  // 続きは、別の協調側 (アラームか、次の DDL) が進めてもよい。
  action ddlDrive: bool = all { slot.id != 0, not(slot.done), slot' = { ...slot, done: true }, job' = job }
  action ddlFinish: bool = all { job.phase == "running", slot.done, job' = { ...job, phase: "ok" }, slot' = slot }
  action step = any { ddlStart, ddlFail, ddlDrive, ddlFinish }

  val jobExact: bool = and { job.phase != "exists", job.applied <= 1, job.phase == "ok" implies slot.done }
  val noResumeAfterFailure: bool = not(job.phase == "ok" and job.attempts > 1)
}
module q2e_online_ddl {
  import q2e_online_ddl_retry(BUG_FRESH_JOB_ID = false).*
  run ddlResumeTest =
    init.then(ddlStart).then(ddlFail).then(ddlDrive).then(ddlStart).then(ddlFinish)
      .expect(and { jobExact, job.phase == "ok", job.applied == 1 })
}
module q2e_red_fresh_job_id {
  import q2e_online_ddl_retry(BUG_FRESH_JOB_ID = true).*
}

// 1 つの要求 (Hrana の batch、文が複数ある 1 つの文面) の中の、やり直してよい範囲。要求の段は、取引の外ならそれぞれが 1 つの
// 単位で、BEGIN から COMMIT までは全体で 1 つの単位になる。境目は文面でなく、接続の状態から決める。
//   - noStepTwice: 確定した段は 2 度実行しない。
//   - openUntouched: 要求の前から開いていた取引は、何もやり直さない (前の要求の答えを、利用者が既に見ている)。
//   - lastRunOnly: 段の条件 (ok・error) が見る結果は、最後の回のものだけである。
module q2e_request_boundary {
  const BUG_RESTART_REQUEST: bool     // 要求の始めからやり直す
  const BUG_RETRY_OPEN: bool          // 前から開いていた取引の中の段もやり直す
  const BUG_STALE_RESULTS: bool       // やり直すときに、前の回の結果を消さない

  pure val MAX_ATTEMPTS: int = 2
  pure val SCRIPTS: Set[List[str]] = Set(
    ["write", "begin", "write", "commit", "write"],
    ["begin", "write", "write", "commit"],
    ["write", "write", "commit"],
    ["begin", "write", "write"],
  )

  var script: List[str]
  var openBefore: bool
  var pos: int
  var open: bool
  var unitAt: int                     // 今の単位の始まり。-1 はやり直せる単位の中にいない
  var attempts: int
  var pending: Set[int]               // 開いた取引の中で実行した段
  var applied: int -> int             // 段ごとの、確定した回数
  var results: int -> int             // 段ごとの結果 (0 なし、n は n 回目の実行の成功)
  var run_: int
  var retriedOpen: bool
  var done: bool

  action init = {
    nondet s = SCRIPTS.oneOf()
    nondet o = Set(true, false).oneOf()
    all {
      script' = s,
      openBefore' = (o and s[0] != "begin"),
      open' = (o and s[0] != "begin"),
      pos' = 0, unitAt' = -1, attempts' = 0, pending' = Set(),
      applied' = 0.to(4).mapBy(_ => 0), results' = 0.to(4).mapBy(_ => 0),
      run_' = 1, retriedOpen' = false, done' = false,
    }
  }
  action fixed = all { script' = script, openBefore' = openBefore }
  // 要求の残りに、取引を終える段があるか。
  val endsLater: bool = pos.to(script.length() - 1).exists(i => script[i] == "commit")
  val unitStart: int = if (open or unitAt >= 0) unitAt else pos

  action succeed: bool = all {
    not(done), pos < script.length(),
    val op = script[pos]
    val nextOpen = if (op == "begin") true else if (op == "commit") false else open
    all {
      open' = nextOpen,
      pending' = if (nextOpen) pending.union(if (op == "write") Set(pos) else Set()) else Set(),
      applied' = 0.to(4).mapBy(i =>
        if ((op == "commit" and open and pending.contains(i)) or (op == "write" and not(open) and i == pos)) applied.get(i) + 1
        else applied.get(i)),
      unitAt' = if (nextOpen) unitStart else -1,
      attempts' = if (nextOpen) attempts else 0,
    },
    results' = results.set(pos, run_),
    pos' = pos + 1, run_' = run_, retriedOpen' = retriedOpen, done' = (pos + 1 == script.length()), fixed,
  }
  // 競合。どの段でも起こり、その回の取引は何も残さない。
  action conflict: bool = all {
    not(done), pos < script.length(),
    val mine = unitStart >= 0 or BUG_RETRY_OPEN
    val from = if (BUG_RESTART_REQUEST or unitStart < 0) 0 else unitStart
    if (mine and (not(open) or endsLater) and attempts < MAX_ATTEMPTS) all {
      pos' = from,
      unitAt' = if (unitStart < 0) -1 else from,
      open' = (open and unitStart < 0),
      pending' = Set(), attempts' = attempts + 1, applied' = applied,
      results' = if (BUG_STALE_RESULTS) results else 0.to(4).mapBy(i => if (i >= from) 0 else results.get(i)),
      run_' = run_ + 1,
      retriedOpen' = (retriedOpen or unitStart < 0), done' = false, fixed,
    } else all {
      // 失敗を利用者に返して要求を終える。
      done' = true, pos' = pos, unitAt' = unitAt, open' = open, pending' = pending, attempts' = attempts, applied' = applied,
      results' = results, run_' = run_, retriedOpen' = retriedOpen, fixed,
    },
  }
  action step = any { succeed, conflict }

  val noStepTwice: bool = 0.to(4).forall(i => applied.get(i) <= 1)
  val openUntouched: bool = not(retriedOpen)
  val lastRunOnly: bool = 0.to(4).forall(i => i >= pos implies results.get(i) == 0)
  val boundary: bool = and { noStepTwice, openUntouched, lastRunOnly }
  val noWholeTxnRetry: bool = not(done and not(open) and unitAt == -1 and run_ > 1 and pos == script.length())
}
module q2e_boundary {
  import q2e_request_boundary(BUG_RESTART_REQUEST = false, BUG_RETRY_OPEN = false, BUG_STALE_RESULTS = false).*
}
module q2e_red_restart_request {
  import q2e_request_boundary(BUG_RESTART_REQUEST = true, BUG_RETRY_OPEN = false, BUG_STALE_RESULTS = false).*
}
module q2e_red_retry_open_txn {
  import q2e_request_boundary(BUG_RESTART_REQUEST = false, BUG_RETRY_OPEN = true, BUG_STALE_RESULTS = false).*
}
module q2e_red_stale_step_results {
  import q2e_request_boundary(BUG_RESTART_REQUEST = false, BUG_RETRY_OPEN = false, BUG_STALE_RESULTS = true).*
}
