// I2。Region 1,2 に各 1 キー。現在行、空の範囲、両行の更新を別の負荷で調べる。
// 行の値は書き手の番号。0 は初期行、-1 は空集合。時刻には 1 からの整数を使う。
module protocol {
  const fault: str
  pure val regions = Set(1, 2)
  pure val ids = Set(1, 2)
  pure def hi(a, b) = if (a > b) a else b
  pure val zero = Map(1 -> 0, 2 -> 0)
  type Times = int -> int
  type Tx = { state: str, start: int, seen: Times, prep: Times, c: int,
              result: Times, ack: Set[int], retried: bool, ok: bool }
  pure val fresh = { state: "idle", start: 0, seen: zero, prep: zero, c: 0,
                     result: zero, ack: Set(), retried: false, ok: false }
  var workload: str
  var tx: int -> Tx
  var rows: int -> Set[int]
  var clock: Times
  var ceiling: Times
  var ro: { start: int, seen: Times }

  action setup(w: str): bool = all {
    workload' = w, tx' = ids.mapBy(i => fresh), rows' = regions.mapBy(r => Set()),
    clock' = regions.mapBy(r => 1), ceiling' = regions.mapBy(r => 1),
    ro' = { start: 0, seen: Map(1 -> -2, 2 -> -2) },
  }
  action init = {
    nondet w = Set("skew", "empty", "update", "shared").oneOf()
    setup(w)
  }

  // skew/empty は x を読んで y を書く取引とその逆。update は 2PC と単一 Region の 1PC。
  def onePC(i) = workload == "update" and i == 2
  def parts(i) = if (onePC(i)) Set(1) else regions
  // shared は両方が x を読んで y を書く。x の共有予約は同時に取得できる。
  def reads(i, r) =
    if (workload == "shared") r == 1 else if (workload == "update") parts(i).contains(r) else i == r
  def writes(i, r) =
    if (workload == "shared") r == 2 else if (workload == "update") parts(i).contains(r) else i != r
  def base(r) = if (workload == "empty" and r == 1) -1 else 0
  def now(rs) = rs.fold(1, (h, r) => hi(h, clock.get(r)))
  def live(i, r) = tx.get(i).prep.get(r) > 0 and tx.get(i).result.get(r) == 0
  def shared(i, r) = reads(i, r) and fault != "noRead"
  def conflict(i, r) = {
    val j = 3 - i
    live(j, r) and ((writes(i, r) and (writes(j, r) or shared(j, r))) or
                    (reads(i, r) and writes(j, r)))
  }
  def visible(r, t) = rows.get(r).fold(base(r), (v, j) =>
    if (tx.get(j).c > t) v
    else if (v <= 0) j
    else if (tx.get(j).c > tx.get(v).c) j else v)
  def snapshot(t) = regions.mapBy(r => visible(r, t))

  // 他 Region で既に T=C を観測していると (T, prep] の検証だけでは遅着 C を拾えない。
  // 読取対象の Write-Intent は先に解決するか、直ちに読取を拒否する。
  def readable(i) = regions.forall(r =>
    not(reads(i, r) and live(3 - i, r) and writes(3 - i, r)))
  action begin(i: int): bool = {
    val t = now(parts(i))
    all {
      tx.get(i).state == "idle", readable(i) or fault == "dirtySnapshot",
      tx' = tx.set(i, { ...fresh, state: "open", start: t, seen: snapshot(t) }),
      workload' = workload, rows' = rows, clock' = clock, ceiling' = ceiling, ro' = ro,
    }
  }
  // 読取専用の第 3 取引。T を固定して両 Region を任意順に読む。-2 は未読。
  // 時刻の採取時点で両者に T を伝え、新たな 1PC が T 以下で確定するのを防ぐ。
  action observe(r: int): bool = {
    val t = if (ro.start == 0) now(regions) else ro.start
    all {
      ro.seen.get(r) == -2, ids.forall(i => not(live(i, r) and writes(i, r))),
      ro' = { start: t, seen: ro.seen.set(r, visible(r, t)) },
      clock' = regions.mapBy(k => hi(clock.get(k), t)),
      ceiling' = regions.mapBy(k => hi(ceiling.get(k), t)),
      workload' = workload, tx' = tx, rows' = rows,
    }
  }

  // 未決定での再起動・競合・中断は presumed abort。決定後は揮発性の受領確認だけを失う。
  action recover(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "open" or x.state == "committed",
      tx' = tx.set(i, { ...x, state: if (x.state == "open") "abort" else x.state,
                        retried: x.retried or x.ack.size() > 0, ack: Set() }),
      workload' = workload, rows' = rows, clock' = clock, ceiling' = ceiling, ro' = ro,
    }
  }

  // 同期の検証と予約。競合を検出した RPC は即座に失敗し、待機列を作らない。
  def stamp(i, r) = hi(clock.get(r), tx.get(i).start) + 1
  def valid(i, r) = and {
    not(conflict(i, r)),
    (fault == "noEmpty" and reads(i, r) and tx.get(i).seen.get(r) == -1) or
      rows.get(r).forall(j => tx.get(j).c <= tx.get(i).start or tx.get(j).c > stamp(i, r)),
  }
  action prepare(i: int, r: int): bool = {
    val x = tx.get(i)
    val p = stamp(i, r)
    all {
      x.state == "open", not(onePC(i)), x.prep.get(r) == 0,
      if (not(valid(i, r))) recover(i) else all {
        tx' = tx.set(i, { ...x, prep: x.prep.set(r, p) }),
        clock' = clock.set(r, p), ceiling' = ceiling.set(r, p),
        workload' = workload, rows' = rows, ro' = ro,
      },
    }
  }
  action localCommit = {
    val x = tx.get(2)
    val c = stamp(2, 1) + 1
    all {
      onePC(2), x.state == "open", valid(2, 1),
      tx' = tx.set(2, { ...x, state: "local", c: c, result: zero.set(1, c), ok: true }),
      rows' = rows.set(1, rows.get(1).union(Set(2))),
      clock' = clock.set(1, c), ceiling' = ceiling.set(1, c),
      workload' = workload, ro' = ro,
    }
  }

  // 固定 TxDO(i) の決定だけを永続化。c は GC 後も検査用履歴として保持する。
  action decide(i: int): bool = {
    val x = tx.get(i)
    val c = regions.fold(x.start, (h, r) => hi(h, x.prep.get(r))) + 1
    all {
      x.state == "open", regions.forall(r => x.prep.get(r) > 0),
      tx' = tx.set(i, { ...x, state: "committed", c: c }),
      workload' = workload, rows' = rows, clock' = clock, ceiling' = ceiling, ro' = ro,
    }
  }
  action restart(r: int): bool = all {
    clock' = clock.set(r, if (fault == "lostClock") 1 else ceiling.get(r)),
    ceiling' = ceiling, rows' = rows, tx' = tx, workload' = workload, ro' = ro,
  }

  // 遅延・欠落は任意の配送順と再送で表す。適用と ACK を分け、再送時は保存した結果を返す。
  action finalize(i: int, r: int): bool = {
    val x = tx.get(i)
    val result = if (x.state == "committed") x.c else -1
    val h = hi(clock.get(r), result)
    all {
      live(i, r), x.state != "open",
      tx' = tx.set(i, { ...x, result: x.result.set(r, result) }),
      rows' = if (result > 0 and writes(i, r)) rows.set(r, rows.get(r).union(Set(i))) else rows,
      clock' = clock.set(r, h), ceiling' = ceiling.set(r, h),
      workload' = workload, ro' = ro,
    }
  }
  action confirm(i: int, r: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "committed", x.result.get(r) > 0,
      tx' = tx.set(i, { ...x, ack: x.ack.union(Set(r)) }),
      workload' = workload, rows' = rows, clock' = clock, ceiling' = ceiling, ro' = ro,
    }
  }
  action reply(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "committed", not(x.ok), x.ack == regions or fault == "async",
      tx' = tx.set(i, { ...x, ok: true }),
      workload' = workload, rows' = rows, clock' = clock, ceiling' = ceiling, ro' = ro,
    }
  }
  action forget(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "committed",
      (x.ok and x.ack == regions) or (fault == "earlyGC" and x.ack.size() == 1),
      tx' = tx.set(i, { ...x, state: "forgotten", ack: Set() }),
      workload' = workload, rows' = rows, clock' = clock, ceiling' = ceiling, ro' = ro,
    }
  }

  action step = any {
    localCommit,
    nondet r = regions.oneOf()
    any { restart(r), observe(r) },
    nondet i = ids.oneOf()
    any {
      begin(i), decide(i), recover(i), reply(i), forget(i),
      nondet r = regions.oneOf()
      any { prepare(i, r), finalize(i, r), confirm(i, r) },
    },
  }

  // 独立の逐次履歴。確定した書き手を C 順に並べて各読取を再生する。
  // 同じ行の競合に同時刻を許さない。読取専用は T と同時刻の書込の直後。
  def replay(r, bound) = {
    val a = if (writes(1, r) and tx.get(1).c <= bound) tx.get(1).c else 0
    val b = if (writes(2, r) and tx.get(2).c <= bound) tx.get(2).c else 0
    if (a + b == 0) base(r) else if (a > b) 1 else 2
  }
  val serializable = and {
    ids.forall(i => {
      val x = tx.get(i)
      x.c == 0 or and {
        x.c > x.start,
        parts(i).forall(r => x.c > x.prep.get(r) and
          (not(reads(i, r)) or x.seen.get(r) == replay(r, x.c - 1))),
      }
    }),
    tx.get(1).c == 0 or tx.get(1).c != tx.get(2).c,
    regions.forall(r => ro.seen.get(r) == -2 or ro.seen.get(r) == replay(r, ro.start)),
  }
  // 各 Region 自身が発行できる時刻で即座にプローブする。後続の上書きは許す。
  val postCommitVisible = ids.forall(i => {
    val x = tx.get(i)
    not(x.ok) or parts(i).forall(r => {
      val latest = visible(r, clock.get(r))
      and {
        clock.get(r) >= x.c, x.result.get(r) == x.c,
        not(writes(i, r)) or (if (latest <= 0) false else tx.get(latest).c >= x.c),
      }
    })
  })
  val atomicOutcome = ids.forall(i => regions.forall(r => {
    val x = tx.get(i)
    val result = x.result.get(r)
    and {
      result == 0 or (if (x.c > 0) result == x.c else result == -1),
      rows.get(r).contains(i) == (writes(i, r) and result > 0),
      x.c == 0 or not(parts(i).contains(r)) or result == x.c or live(i, r),
    }
  }))
  val safe = serializable and postCommitVisible and atomicOutcome
  val noVisibleCommit = not(workload == "update" and tx.get(1).ok and tx.get(1).retried and
    tx.get(2).ok and ro.seen == Map(1 -> 2, 2 -> 1))
  val noAbort = not(tx.get(1).result == Map(1 -> -1, 2 -> -1))
}

module q2_txdo_2pc_serializable {
  import protocol(fault = "none").*
  run commitTest = setup("update").then(begin(1)).then(prepare(1, 2)).then(prepare(1, 1))
    .then(decide(1)).then(finalize(1, 2)).then(confirm(1, 2)).then(recover(1))
    .then(restart(1)).then(finalize(1, 1)).then(confirm(1, 1)).then(confirm(1, 2))
    .then(reply(1)).then(forget(1)).then(restart(1)).then(begin(2)).then(localCommit)
    .then(observe(2)).then(observe(1)).expect(safe and not(noVisibleCommit))
  run noWaitTest = setup("shared").then(begin(1)).then(begin(2))
    .then(prepare(1, 1)).then(prepare(2, 1)).expect(live(1, 1) and live(2, 1))
    .then(prepare(1, 2)).then(prepare(2, 2)).expect(tx.get(2).state == "abort")
    .then(finalize(2, 1)).then(decide(1)).expect(safe)
  run abortTest = setup("empty").then(begin(1)).then(prepare(1, 1)).then(prepare(1, 2))
    .then(restart(2)).then(recover(1)).then(finalize(1, 1)).then(finalize(1, 2))
    .then(observe(2)).then(observe(1)).expect(safe and not(noAbort) and ro.seen == Map(1 -> -1, 2 -> 0))
}
module q2_red_no_read_intent { import protocol(fault = "noRead").* }
module q2_red_async_finalize { import protocol(fault = "async").* }
module q2_red_no_hlc_ceiling { import protocol(fault = "lostClock").* }
module q2_red_gc_before_ack { import protocol(fault = "earlyGC").* }
module q2_red_no_empty_check { import protocol(fault = "noEmpty").* }
module q2_red_read_through_intent { import protocol(fault = "dirtySnapshot").* }
