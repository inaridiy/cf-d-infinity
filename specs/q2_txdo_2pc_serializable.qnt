// I2。Region 1,2 に各 1 キー。現在行、空の範囲、両行の更新、Region ごとに閉じた更新を別の負荷で調べる。
// どの action も触れる Region は 1 つだけで、開始時に MetaDO や他の Region へ時刻を配らない。
// 行の値は書き手の番号。0 は初期行、-1 は空集合、-2 は未読。
module protocol {
  const fault: str
  pure val regions = Set(1, 2)
  // 1,2 は更新取引。3 は両 Region を読むだけの取引で、予約も決定も持たない。
  pure val ids = Set(1, 2)
  pure val everyone = Set(1, 2, 3)
  pure val unread = -2
  pure def hi(a, b) = if (a > b) a else b

  // HLC は「物理部 * unit + 論理部」。物理時計のずれは常に maxOffset 以下。
  pure val unit = 100
  pure val maxOffset = 1
  pure val horizon = 3
  // 論理部の大小は Region 間で比べられない。上端は物理部だけに足し、その物理時刻の全ての論理部を含める。
  def maxReadTs(t) = if (fault == "logicalLimit") t + maxOffset * unit
                     else (t / unit + maxOffset + 1) * unit - 1

  pure val zero = Map(1 -> 0, 2 -> 0)
  type Times = int -> int
  // prior は最初の読取の時点で OK 済みだった取引。実時間の順序の照合だけに使う。
  type Tx = { met: Set[int], state: str, start: int, limit: int, bump: int, seen: Times, prior: Set[int],
              prep: Times, c: int, result: Times, ack: Set[int], retried: bool, ok: bool }
  pure val fresh = { met: Set(), state: "idle", start: 0, limit: 0, bump: 0, seen: regions.mapBy(r => unread),
                     prior: Set(), prep: zero, c: 0, result: zero, ack: Set(), retried: false, ok: false }
  var workload: str
  var tx: int -> Tx
  var rows: int -> Set[int]
  var wall: Times
  var clock: Times

  action setup(w: str): bool = all {
    workload' = w, tx' = everyone.mapBy(i => fresh), rows' = regions.mapBy(r => Set()),
    wall' = regions.mapBy(r => 1), clock' = regions.mapBy(r => unit),
  }
  action init = {
    nondet w = Set("skew", "empty", "update", "shared", "local").oneOf()
    setup(w)
  }

  // skew/empty は x を読んで y を書く取引とその逆。update は 2PC と単一 Region の 1PC。
  // local は別々の Region に閉じた 1PC 2 件で、互いの時計を進め合う機会がない。
  def onePC(i) = workload == "local" or (workload == "update" and i == 2)
  def parts(i) = if (i == 3 or not(onePC(i))) regions else if (workload == "local") Set(i) else Set(1)
  // shared は両方が x を読んで y を書く。x の共有予約は同時に取得できる。
  def reads(i, r) =
    if (i == 3 or workload == "update" or workload == "local") parts(i).contains(r)
    else if (workload == "shared") r == 1 else i == r
  def writes(i, r) =
    if (i == 3) false else if (workload == "update" or workload == "local") parts(i).contains(r)
    else if (workload == "shared") r == 2 else i != r
  def base(r) = if (workload == "empty" and r == 1) -1 else 0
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
  def issue(r) = hi(clock.get(r) + 1, wall.get(r) * unit)
  def stamp(i, r) = hi(issue(r), tx.get(i).start + 1)

  // 確定時刻は全 prep_ts より後なので、prep_ts >= t の予約は t 以下では確定しない。
  // それより前の予約は t 以下で確定済みかもしれず、解決するまで読取を返さない。
  def settled(r, t) = ids.forall(j =>
    not(live(j, r) and writes(j, r) and tx.get(j).prep.get(r) < t))
  def changed(r, t, u) = rows.get(r).exists(j => tx.get(j).c > t and tx.get(j).c <= u)

  // 1 Region への 1 RPC。最初に触れた Region の時計だけで readTs を決める。
  // 次の Region に (readTs, maxReadTs] の版があれば、開始前に終わった確定かもしれないので値を返さず、
  // その版の時刻を bump に控えて refresh に進む。上端は引き上げ後も最初の値のまま動かさない。
  action read(i: int, r: int): bool = {
    val x = tx.get(i)
    val first = x.state == "idle"
    val t = if (first) issue(r) else x.start
    // 窓より後の版が最新でも、その下に窓の中の版があり得る。最新版だけの判定では見落とす。
    val newest = if (x.met.contains(r)) 0 else if (fault == "latestOnly" and rows.get(r).exists(j => tx.get(j).c > x.limit)) 0 else
      rows.get(r).fold(0, (h, j) =>
        if (tx.get(j).c > t and tx.get(j).c <= x.limit) hi(h, tx.get(j).c) else h)
    all {
      first or x.state == "open", x.bump == 0, reads(i, r), x.seen.get(r) == unread,
      settled(r, t) or fault == "dirtySnapshot",
      if (newest > 0 and fault != "skipUncertain") all {
        tx' = tx.set(i, { ...x, bump: newest, met: x.met.union(Set(r)) }), clock' = clock,
      } else all {
        tx' = tx.set(i, { ...x, met: x.met.union(Set(r)), state: "open", start: t, seen: x.seen.set(r, visible(r, t)),
                          limit: if (first) maxReadTs(t) else x.limit,
                          prior: if (first) ids.filter(j => tx.get(j).ok) else x.prior }),
        // 以後この Region で発行する予約と確定を readTs より後にする。
        clock' = clock.set(r, hi(clock.get(r), t)),
      },
      workload' = workload, rows' = rows, wall' = wall,
    }
  }
  action pinned(i: int, r: int): bool = {
    val x = tx.get(i)
    val t = issue(r)
    all {
      x.state == "idle", reads(i, r),
      tx' = tx.set(i, { ...x, state: "open", start: t, limit: maxReadTs(t), met: Set(r),
                        prior: ids.filter(j => tx.get(j).ok) }),
      clock' = clock.set(r, t), workload' = workload, rows' = rows, wall' = wall,
    }
  }
  action probe(i: int, r: int): bool = {
    val x = tx.get(i)
    val newest = rows.get(r).fold(0, (h, j) =>
        if (tx.get(j).c > x.start and tx.get(j).c <= x.limit) hi(h, tx.get(j).c) else h)
    all {
      x.state == "open", x.bump == 0, reads(i, r), x.seen.get(r) == unread, not(x.met.contains(r)),
      tx' = tx.set(i, { ...x, bump: newest, met: x.met.union(Set(r)) }),
      clock' = if (newest > 0) clock else clock.set(r, hi(clock.get(r), x.start)),
      workload' = workload, rows' = rows, wall' = wall,
    }
  }
  // 読取済みの Region への 1 RPC。(readTs, bump] に変更がなく、その範囲で確定し得る予約もなければ、
  // 時計を bump まで進めて読んだ値を引き継ぐ。だめなら bump を新しい readTs として読み直す。
  action refresh(i: int): bool = {
    val x = tx.get(i)
    val old = regions.filter(r => x.seen.get(r) != unread)
    val clean = old.forall(r => not(changed(r, x.start, x.bump)) and
      (settled(r, x.bump) or fault == "refreshIntent"))
    all {
      x.bump > 0,
      tx' = tx.set(i, { ...x, start: x.bump, bump: 0, seen: if (clean) x.seen else fresh.seen }),
      clock' = if (clean and fault != "refreshClock")
        regions.mapBy(r => if (old.contains(r)) hi(clock.get(r), x.bump) else clock.get(r)) else clock,
      workload' = workload, rows' = rows, wall' = wall,
    }
  }

  // 未決定での再起動・競合・中断は presumed abort。決定後は揮発性の受領確認だけを失う。
  action recover(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "open" or x.state == "committed",
      tx' = tx.set(i, if (x.state == "open") { ...fresh, state: "abort", prep: x.prep }
                      else { ...x, retried: x.retried or x.ack.size() > 0, ack: Set() }),
      workload' = workload, rows' = rows, wall' = wall, clock' = clock,
    }
  }

  // 同期の検証と予約。競合を検出した RPC は即座に失敗し、待機列を作らない。
  def valid(i, r) = and {
    not(conflict(i, r)),
    (fault == "noEmpty" and reads(i, r) and tx.get(i).seen.get(r) == -1) or
      not(reads(i, r)) or not(changed(r, tx.get(i).start, stamp(i, r))),
  }
  def ready(i) = tx.get(i).state == "open" and
    regions.forall(r => not(reads(i, r)) or tx.get(i).seen.get(r) != unread)
  action prepare(i: int, r: int): bool = {
    val x = tx.get(i)
    val p = stamp(i, r)
    all {
      ready(i), not(onePC(i)), x.prep.get(r) == 0,
      if (not(valid(i, r))) recover(i) else all {
        tx' = tx.set(i, { ...x, prep: x.prep.set(r, p) }), clock' = clock.set(r, p),
        workload' = workload, rows' = rows, wall' = wall,
      },
    }
  }
  // 1PC。読取と確定が 1 Region に閉じれば、その Region の時計だけで決まる。間に何も挟まない
  // 「read の直後の localCommit」が、読取と確定を 1 RPC にまとめた自動確定に当たる。
  action localCommit(i: int): bool = {
    val x = tx.get(i)
    val r = if (workload == "local") i else 1
    val c = stamp(i, r)
    all {
      onePC(i), ready(i), valid(i, r),
      tx' = tx.set(i, { ...x, state: "local", c: c, result: zero.set(r, c), ok: true }),
      rows' = rows.set(r, rows.get(r).union(Set(i))), clock' = clock.set(r, c),
      workload' = workload, wall' = wall,
    }
  }

  // 固定 TxDO(i) の決定だけを永続化。c は GC 後も検査用履歴として保持する。
  action decide(i: int): bool = {
    val x = tx.get(i)
    val c = regions.fold(x.start, (h, r) => hi(h, x.prep.get(r))) + 1
    all {
      x.state == "open", regions.forall(r => x.prep.get(r) > 0),
      tx' = tx.set(i, { ...x, state: "committed", c: c }),
      workload' = workload, rows' = rows, wall' = wall, clock' = clock,
    }
  }
  // 2PC は両 Region の時計を揃えるので、物理時計のずれは片方だけで確定する負荷で動かす。
  // wideSkew は故障ではなく、全ての負荷で動かす拡張検査 (README)。
  action tick(r: int): bool = all {
    Set("update", "local").contains(workload) or fault == "wideSkew",
    wall.get(r) < horizon, wall.get(r) < wall.get(3 - r) + maxOffset,
    wall' = wall.set(r, wall.get(r) + 1),
    workload' = workload, tx' = tx, rows' = rows, clock' = clock,
  }
  // 発行のたびに上限を永続化するので、再起動後の時計は最後の発行時刻に等しい。
  // aheadClock は余裕を持たせた上限から再開し、物理時計より窓の幅を超えて進む故障。
  action restart(r: int): bool = all {
    clock' = if (fault == "lostClock") clock.set(r, wall.get(r) * unit)
             else if (fault == "aheadClock")
               clock.set(r, hi(clock.get(r), maxReadTs(wall.get(r) * unit) + 1)) else clock,
    workload' = workload, rows' = rows, tx' = tx, wall' = wall,
  }

  // 遅延・欠落は任意の配送順と再送で表す。適用と ACK を分け、再送時は保存した結果を返す。
  action finalize(i: int, r: int): bool = {
    val x = tx.get(i)
    val result = if (x.state == "committed") x.c else -1
    all {
      live(i, r), x.state != "open",
      tx' = tx.set(i, { ...x, result: x.result.set(r, result) }),
      rows' = if (result > 0 and writes(i, r)) rows.set(r, rows.get(r).union(Set(i))) else rows,
      clock' = clock.set(r, hi(clock.get(r), result)), workload' = workload, wall' = wall,
    }
  }
  action confirm(i: int, r: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "committed", x.result.get(r) > 0,
      tx' = tx.set(i, { ...x, ack: x.ack.union(Set(r)) }),
      workload' = workload, rows' = rows, wall' = wall, clock' = clock,
    }
  }
  action reply(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "committed", not(x.ok), x.ack == regions or fault == "async",
      tx' = tx.set(i, { ...x, ok: true }),
      workload' = workload, rows' = rows, wall' = wall, clock' = clock,
    }
  }
  action forget(i: int): bool = {
    val x = tx.get(i)
    all {
      x.state == "committed",
      (x.ok and x.ack == regions) or (fault == "earlyGC" and x.ack.size() == 1),
      tx' = tx.set(i, { ...x, state: "forgotten", ack: Set() }),
      workload' = workload, rows' = rows, wall' = wall, clock' = clock,
    }
  }

  action step = any {
    nondet r = regions.oneOf()
    any { restart(r), tick(r) },
    nondet i = everyone.oneOf()
    any {
      refresh(i),
      nondet r = regions.oneOf()
      any { read(i, r), probe(i, r), pinned(i, r) },
    },
    nondet i = ids.oneOf()
    any {
      localCommit(i), decide(i), recover(i), reply(i), forget(i),
      nondet r = regions.oneOf()
      any { prepare(i, r), finalize(i, r), confirm(i, r) },
    },
  }

  // 独立の逐次履歴。確定した書き手を C 順に並べて各読取を再生する。
  // 同じ行の競合に同時刻を許さない。読取専用は readTs と同時刻の書込の直後。
  def replay(r, bound) = {
    val a = if (writes(1, r) and tx.get(1).c <= bound) tx.get(1).c else 0
    val b = if (writes(2, r) and tx.get(2).c <= bound) tx.get(2).c else 0
    if (a + b == 0) base(r) else if (a > b) 1 else 2
  }
  def agrees(i, bound) = regions.forall(r =>
    tx.get(i).seen.get(r) == unread or tx.get(i).seen.get(r) == replay(r, bound))
  val serializable = and {
    ids.forall(i => {
      val x = tx.get(i)
      x.c == 0 or and {
        x.c > x.start, parts(i).forall(r => x.c > x.prep.get(r)), agrees(i, x.c - 1),
      }
    }),
    tx.get(1).c == 0 or tx.get(1).c != tx.get(2).c or parts(1).intersect(parts(2)) == Set(),
    agrees(3, tx.get(3).start),
  }
  // 最初の読取より前に OK を返した取引は、どの Region から読み始めても見える。
  // 同じ Region に触れた取引の C も実時間の順になる。
  val strictExternalOrder = everyone.forall(i => {
    val x = tx.get(i)
    x.prior.forall(j => and {
      regions.forall(r => {
        val v = x.seen.get(r)
        v == unread or not(writes(j, r)) or (if (v <= 0) false else tx.get(v).c >= tx.get(j).c)
      }),
      x.c == 0 or x.c > tx.get(j).c or parts(i).intersect(parts(j)) == Set(),
    })
  })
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
  // 不確実性窓の前提。どの HLC の物理部も、その時点で最も進んだ物理時計を超えない。
  val clockBounded = regions.forall(r =>
    clock.get(r) / unit <= hi(wall.get(1), wall.get(2)))
  val safe = and { serializable, strictExternalOrder, postCommitVisible, atomicOutcome, clockBounded }
  val noVisibleCommit = not(workload == "update" and tx.get(1).ok and tx.get(1).retried and
    tx.get(2).ok and tx.get(3).seen == Map(1 -> 2, 2 -> 1))
  val noAbort = not(tx.get(1).result == Map(1 -> -1, 2 -> -1))
  // 遅れた Region 2 から読み始め、Region 1 で先に終わった確定を、読取済みの値を保ったまま readTs を
  // 引き上げて読む。物理部が Region 2 の物理時計を超える start は引き上げでしか生じない。
  val noReadRefresh = not(and {
    workload == "local", tx.get(3).prior.contains(1), tx.get(3).start == tx.get(1).c,
    tx.get(3).start / unit > wall.get(2), tx.get(3).seen == Map(1 -> 1, 2 -> 0),
  })
}

module q2_txdo_2pc_serializable {
  import protocol(fault = "none").*
  run commitTest = setup("update").then(read(1, 1)).then(read(1, 2)).then(prepare(1, 2)).then(prepare(1, 1))
    .then(decide(1)).then(finalize(1, 2)).then(confirm(1, 2)).then(recover(1))
    .then(restart(1)).then(finalize(1, 1)).then(confirm(1, 1)).then(confirm(1, 2))
    .then(reply(1)).then(forget(1)).then(restart(1)).then(read(2, 1)).then(localCommit(2))
    .then(read(3, 2)).then(read(3, 1)).then(refresh(3)).then(read(3, 1))
    .expect(safe and not(noVisibleCommit))
  run noWaitTest = setup("shared").then(read(1, 1)).then(read(2, 1))
    .then(prepare(1, 1)).then(prepare(2, 1)).expect(live(1, 1) and live(2, 1))
    .then(prepare(1, 2)).then(prepare(2, 2)).expect(tx.get(2).state == "abort")
    .then(finalize(2, 1)).then(decide(1)).expect(safe)
  run abortTest = setup("empty").then(read(1, 1)).then(prepare(1, 1)).then(prepare(1, 2))
    .then(restart(2)).then(recover(1)).then(finalize(1, 1)).then(finalize(1, 2))
    .then(read(3, 2)).then(read(3, 1))
    .expect(safe and not(noAbort) and tx.get(3).seen == Map(1 -> -1, 2 -> 0))
  run refreshTest = setup("local").then(tick(1)).then(read(1, 1)).then(localCommit(1))
    .then(read(3, 2)).then(read(3, 1)).expect(tx.get(3).bump == tx.get(1).c)
    .then(refresh(3)).expect(tx.get(3).seen.get(2) == 0 and clock.get(2) == tx.get(1).c)
    .then(read(3, 1)).then(read(2, 2)).then(localCommit(2))
    .expect(safe and not(noReadRefresh) and tx.get(2).c > tx.get(1).c)
  // 読取済みの Region 2 に (readTs, bump] の確定があるので、引き上げた時刻から両方を読み直す。
  run rereadTest = setup("local").then(tick(1)).then(read(3, 2)).then(read(2, 2)).then(localCommit(2))
    .then(read(1, 1)).then(localCommit(1)).then(read(3, 1)).then(refresh(3))
    .expect(tx.get(3).seen == Map(1 -> unread, 2 -> unread) and tx.get(3).start == tx.get(1).c)
    .then(read(3, 2)).then(read(3, 1)).expect(safe and tx.get(3).seen == Map(1 -> 1, 2 -> 2))
  // readTs 以後の予約は待たずに読む。同じ予約も、引き上げた後の時刻より前なら解決を待つ。
  run intentTest = setup("update").then(read(1, 1)).then(read(1, 2)).then(read(3, 1))
    .then(prepare(1, 1)).then(prepare(1, 2)).expect(tx.get(1).prep.get(2) >= tx.get(3).start)
    .then(decide(1)).then(finalize(1, 2)).then(read(3, 2)).expect(tx.get(3).bump == tx.get(1).c)
    .then(refresh(3)).expect(tx.get(3).seen.get(1) == unread and not(settled(1, tx.get(3).start)))
    .then(finalize(1, 1)).then(read(3, 1)).then(read(3, 2))
    .expect(safe and tx.get(3).seen == Map(1 -> 1, 2 -> 1))
  // 保証の限界。取引 2 は取引 1 の OK 後に始まったが、どの Region も共有しないので C は逆順になり、
  // 両方と並行する読取には 2 だけが見える。直列化可能だが、実時間順の直列化 (strict) ではない。
  run causalReverseTest = setup("local").then(read(1, 1)).then(read(3, 1)).then(localCommit(1))
    .then(read(2, 2)).then(localCommit(2)).then(read(3, 2))
    .expect(safe and tx.get(2).prior.contains(1) and tx.get(3).seen == Map(1 -> 0, 2 -> 2))
}
module q2_red_no_read_intent { import protocol(fault = "noRead").* }
module q2_red_async_finalize { import protocol(fault = "async").* }
module q2_red_no_hlc_ceiling { import protocol(fault = "lostClock").* }
module q2_red_gc_before_ack { import protocol(fault = "earlyGC").* }
module q2_red_no_empty_check { import protocol(fault = "noEmpty").* }
module q2_red_read_through_intent { import protocol(fault = "dirtySnapshot").* }
module q2_red_skip_uncertainty_refresh { import protocol(fault = "skipUncertain").* }
module q2_red_refresh_ignores_intent { import protocol(fault = "refreshIntent").* }
module q2_red_refresh_no_clock { import protocol(fault = "refreshClock").* }
module q2_red_window_ignores_logical { import protocol(fault = "logicalLimit").* }
module q2_red_window_latest_only { import protocol(fault = "latestOnly").* }
module q2_red_hlc_ahead_of_wall { import protocol(fault = "aheadClock").* }
module q2_wide_skew { import protocol(fault = "wideSkew").* }
