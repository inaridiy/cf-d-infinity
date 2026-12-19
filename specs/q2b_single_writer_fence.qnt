// DINF-R2B-1 (Q2b): 単一書込 Region (W) + 複数読取専用 Region (R_i) の HLC Read-Fence プロトコル (I2・I3)。
//
// 既存の 2PC は全参加者に prepare2pc (read_intent 書込) と TxDO 登録/決定/finalize2pc を要求する。
// 書込先が単一 Region W に閉じ、他 Region R_i は読取専用 (M=1 書込 + N 読取) の取引では:
//   1. W.prepareSingleWriter(readTs, minReadTs = maxSeenClock, readSpans_W, writeOps_W):
//      W 上の衝突検査・write-intent 永続化に加え、prepTs を発行し、
//      **commitTs = prepTs + 1 (> prepTs 厳守)** を仮確定時刻 c として採番し HLC を c 以上に進める。
//   2. 各 R_i.refresh(readTs, bumpTs = c, spans_i):
//      既存の Read-Refresh (変更検査・prep_ts < c の未決書込検査・非オンライン DDL 柵検査・時計前進) を流用する。
//      R_i への SQLite 書込・read_intent・finalize2pc は一切不要。
//   3. W.commitSingleWriter(txId, c):
//      W 自身のローカル SQLite で write-intent を c で適用し ended_txns へ記録する (TxDO RPC 0 回)。
//      期限切れや Split Drain は W.resolveSingleWriter(txId, abort) で W 内の ended_txns に一本化する。
//
// 既存 q2_txdo_2pc_serializable (589 万状態) の状態空間を膨らませず、直交サブモジュールとして全探索する。
module q2b_protocol {
  const fault: str
  pure val regions = Set(1, 2)
  // 1, 2 は更新取引、3 は両 Region を読むだけの検証取引。
  pure val ids = Set(1, 2)
  pure val everyone = Set(1, 2, 3)
  pure val unread = -2
  pure def hi(a, b) = if (a > b) a else b

  pure val unit = 10
  pure val maxOffset = 1
  pure val horizon = 2
  def maxReadTs(t) = (t / unit + maxOffset + 1) * unit - 1

  pure val zero = Map(1 -> 0, 2 -> 0)
  type Times = int -> int

  // 状態:
  //   idle -> open (読取済み) -> sw_prep (W に仮予約済み、proposedC = c) -> sw_validated (R_i 柵通過) -> committed | aborted
  //   1PC は open -> local。
  //   seenClock: 取引が読取応答の stamp.clockTs から観測した全 Region の最大時計 (strictExternalOrder 用)。
  type Tx = {
    state: str,
    start: int,
    limit: int,
    seenClock: int,
    seen: Times,
    prior: Set[int],
    prep: int,          // W 上の prep_ts
    proposedC: int,     // W が採番した仮 commitTs (commitSingleWriter で確定するまで仮)
    c: int,             // 確定した commitTs (未確定なら 0)
    ended: str,         // W 上の ended_txns: "none" | "commit" | "abort"
    everAborted: bool,  // 履歴: resolveSingleWriter が一度でも abort を確定し呼出側へ返したか
    validated: bool,    // 読取専用 Region R_i の refresh(readTs, proposedC) を通過済みか
    ddlChecked: bool,   // R_i の非オンライン DDL 柵を通過済みか
    waitingOn: int,     // Single-Writer refresh で待機中の他 SW 取引 ID (0 = 非待機)
    ok: bool,
    retried: bool,
  }
  pure val fresh: Tx = {
    state: "idle", start: 0, limit: 0, seenClock: 0,
    seen: regions.mapBy(_ => unread), prior: Set(),
    prep: 0, proposedC: 0, c: 0, ended: "none", everAborted: false,
    validated: false, ddlChecked: false, waitingOn: 0, ok: false, retried: false,
  }

  var workload: str
  var tx: int -> Tx
  // rows(r) は Region r の主キー k1 へ確定した取引の集合 (k2 は disjoint 負荷で常に初期値 0 のまま変更しない)。
  var rows: int -> Set[int]
  var wall: Times
  var clock: Times
  // drain 負荷でのみ使用: Region 1 上で進行中の非オンライン DDL 予約の prep_ts (0 なら無し、確定すると ddlCommitted = true)。
  var ddlPrep: int
  var ddlCommitted: bool

  action setup(w: str): bool = all {
    workload' = w,
    tx' = everyone.mapBy(_ => fresh),
    rows' = regions.mapBy(_ => Set()),
    wall' = if (w == "disjoint") Map(1 -> 2, 2 -> 1) else regions.mapBy(_ => 1),
    clock' = if (w == "disjoint") Map(1 -> 2 * unit, 2 -> unit) else regions.mapBy(_ => unit),
    ddlPrep' = 0,
    ddlCommitted' = false,
  }

  action init = {
    nondet w = Set("skew", "disjoint", "drain").oneOf()
    setup(w)
  }

  // 負荷定義:
  // - skew: T1 は R1:k1 を読み R2:k1 に書く (SW, W=2, R=1)。T2 は R2:k1 を読み R1:k1 に書く (SW, W=1, R=2)。
  // - disjoint: T1 は R1:k1 に 1PC 書込 (壁時計の進んだ R1)。T2 は R1:k2 (未変更別キー) を読み R2:k1 に書く (SW, W=2, R=1)。
  // - drain: T1 は R1:k1 を読み R2:k1 に書く (SW, W=2, R=1)。Split Drain / 期限切れによる resolveSingleWriter と、
  //          R1 上の非オンライン DDL 予約 (ddlPrep) と競合し得る。
  def isOnePc(i) = workload == "disjoint" and i == 1
  def isSw(i) = ids.contains(i) and not(isOnePc(i)) and not(workload == "drain" and i == 2)
  def writeReg(i) = if (i == 1 and workload == "skew") 2
                    else if (i == 2 and workload == "skew") 1
                    else if (i == 1 and workload == "disjoint") 1
                    else if (i == 2 and workload == "disjoint") 2
                    else if (i == 1 and workload == "drain") 2
                    else 0
  def readReg(i) = if (writeReg(i) == 0) 0 else 3 - writeReg(i)
  def parts(i) = if (i == 3) regions else if (isOnePc(i)) Set(1) else if (isSw(i)) regions else Set()
  def reads(i, r) = if (i == 3) true else if (isOnePc(i)) r == 1 else if (workload == "disjoint" and i == 2) true else if (isSw(i)) r == readReg(i) else false
  def writes(i, r) = if (i == 3) false else writeReg(i) == r

  def liveWriteIntent(i, r) =
    isSw(i) and writeReg(i) == r and tx.get(i).prep > 0 and tx.get(i).ended == "none"

  def settled(r, t) = ids.forall(j => not(liveWriteIntent(j, r) and tx.get(j).prep < t))

  def visible(r, t) = rows.get(r).fold(0, (v, j) =>
    if (tx.get(j).c > t) v
    else if (v == 0) j
    else if (tx.get(j).c > tx.get(v).c) j else v)

  def changed(r, t, u) = rows.get(r).exists(j => tx.get(j).c > t and tx.get(j).c <= u)
  def issue(r) = hi(clock.get(r) + 1, wall.get(r) * unit)

  // 1 Region からの読取。disjoint の T2 が R1 を読むときは別キー k2 なので k1 の更新では bump も見えない。
  action read(i: int, r: int): bool = {
    val x = tx.get(i)
    val first = x.state == "idle"
    val t = if (first) issue(r) else x.start
    val readingDisjointKey = workload == "disjoint" and i == 2 and r == 1
    // 不確実性窓内の更新がある場合は bump 扱い (ここでは disjoint の k2 以外の他行更新を窓で検出)
    val uncertain = not(first) and not(readingDisjointKey) and changed(r, t, x.limit)
    val valSeen = if (readingDisjointKey) 0 else visible(r, t)
    val nextClock = hi(clock.get(r), t)
    val obsClock = hi(x.seenClock, nextClock)
    all {
      first or x.state == "open",
      reads(i, r),
      x.seen.get(r) == unread,
      settled(r, t),
      not(uncertain),
      tx' = tx.set(i, {
        ...x,
        state: "open",
        start: t,
        limit: if (first) maxReadTs(t) else x.limit,
        seenClock: obsClock,
        seen: x.seen.set(r, valSeen),
        prior: if (first) ids.filter(j => tx.get(j).ok) else x.prior,
      }),
      clock' = clock.set(r, nextClock),
      workload' = workload, rows' = rows, wall' = wall, ddlPrep' = ddlPrep, ddlCommitted' = ddlCommitted,
    }
  }

  // disjoint 負荷の T1 用: R1 上の 1PC 確定。
  action localCommit(i: int): bool = {
    val x = tx.get(i)
    val r = 1
    val c = hi(issue(r), x.start + 1)
    all {
      isOnePc(i),
      x.state == "open",
      x.seen.get(r) != unread,
      settled(r, c),
      not(changed(r, x.start, c)),
      tx' = tx.set(i, { ...x, state: "committed", c: c, ended: "commit", ok: true }),
      rows' = rows.set(r, rows.get(r).union(Set(i))),
      clock' = clock.set(r, c),
      workload' = workload, wall' = wall, ddlPrep' = ddlPrep, ddlCommitted' = ddlCommitted,
    }
  }

  // Step 1 (W.prepareSingleWriter):
  //   W 上で write-intent を置き、prepTs と proposedC = prepTs + 1 を採番する。
  //   minTs に全読取先から観測した最大時計 seenClock を渡すことで strictExternalOrder を保つ。
  action prepareSingleWriter(i: int): bool = {
    val x = tx.get(i)
    val w = writeReg(i)
    val r = readReg(i)
    val minBase = if (fault == "ignoresObservedClock") x.start else hi(x.start, x.seenClock)
    val prepTs = hi(issue(w), minBase + 1)
    val proposedC = if (fault == "commitAtPrepTs") prepTs else prepTs + 1
    all {
      isSw(i),
      x.state == "open",
      regions.forall(rg => not(reads(i, rg)) or x.seen.get(rg) != unread),
      // W 上の他の未決 write-intent とは即時衝突
      ids.forall(j => not(liveWriteIntent(j, w))),
      // W 上で読取区間があれば (start, prepTs] の変更も検査する (1PC/prepare2pc と同一)
      not(reads(i, w)) or not(changed(w, x.start, prepTs)),
      tx' = tx.set(i, { ...x, state: "sw_prep", prep: prepTs, proposedC: proposedC }),
      clock' = clock.set(w, proposedC),
      workload' = workload, rows' = rows, wall' = wall, ddlPrep' = ddlPrep, ddlCommitted' = ddlCommitted,
    }
  }

  // Step 2 (R_i.refresh(readTs, bumpTs = proposedC, spans_i)):
  //   読取専用 Region R_i 上で (start, proposedC] の書込・prep < proposedC の未決書込・非オンライン DDL 柵を検査し、
  //   時計を proposedC 以上に進める。R_i には一切書込まない。
  //   交差する他の Single-Writer 取引 j の write-intent に当たった場合、全順序 (i < j なら待機、i > j なら即時中止) で
  //   待機の輪を構造的に防ぐ (Bundle B P1-2)。
  action validateReadFence(i: int): bool = {
    val x = tx.get(i)
    val r = readReg(i)
    val readingDisjointKey = workload == "disjoint" and i == 2 and r == 1
    val noRowChange = readingDisjointKey or not(changed(r, x.start, x.proposedC))
    val blockers = ids.filter(j => j != i and liveWriteIntent(j, r) and tx.get(j).prep < x.proposedC)
    val noBlockingIntent = fault == "validateIgnoresIntent" or blockers == Set()
    val noDdlFence = fault == "refreshIgnoresDdlFence" or ddlPrep == 0 or ddlPrep >= x.proposedC or ddlCommitted
    val passed = noRowChange and noBlockingIntent and noDdlFence
    val blockerId = blockers.fold(0, (acc, j) => if (j > acc) j else acc)
    // i < blockerId なら待機 (厳密増加 DAG で閉路不能)、i > blockerId なら即時中止 (fault="swWaitCycle" は無条件待機)。
    val waitForBlocker = noRowChange and noDdlFence and not(noBlockingIntent) and blockerId > 0 and (i < blockerId or fault == "swWaitCycle")
    all {
      isSw(i),
      x.state == "sw_prep",
      if (passed) all {
        tx' = tx.set(i, { ...x, state: "sw_validated", validated: true, waitingOn: 0, ddlChecked: ddlPrep == 0 or ddlPrep >= x.proposedC }),
        clock' = if (fault == "validateSkipsClock") clock else clock.set(r, hi(clock.get(r), x.proposedC)),
      } else if (waitForBlocker) all {
        tx' = tx.set(i, { ...x, waitingOn: blockerId }),
        clock' = clock,
      } else all {
        // 検証失敗 (または上位 ID の即時中止): Worker は W の予約を resolveSingleWriter(abort) で即時解放する。
        tx' = tx.set(i, { ...x, state: "aborted", ended: "abort", everAborted: true, waitingOn: 0 }),
        clock' = clock,
      },
      workload' = workload, rows' = rows, wall' = wall, ddlPrep' = ddlPrep, ddlCommitted' = ddlCommitted,
    }
  }

  // Step 3 (W.commitSingleWriter):
  //   W 上の write-intent を proposedC で適用して確定する。
  //   先に resolveSingleWriter(abort) で中止されていた場合は ended == "abort" を見て必ず拒否する。
  //   応答喪失再送時は ended == "commit" を見て同じ c を冪等に返す。
  action commitSingleWriter(i: int): bool = {
    val x = tx.get(i)
    val w = writeReg(i)
    all {
      isSw(i),
      x.state == "sw_validated" or (x.state == "committed" and not(x.retried)),
      if (x.ended == "commit") all {
        // 応答喪失後の冪等再送
        tx' = tx.set(i, { ...x, ok: true, retried: true }),
        rows' = rows, clock' = clock,
      } else if (x.ended == "abort" and fault != "commitAfterAbort") all {
        tx' = tx.set(i, { ...x, state: "aborted" }),
        rows' = rows, clock' = clock,
      } else all {
        tx' = tx.set(i, { ...x, state: "committed", c: x.proposedC, ended: "commit", ok: true }),
        rows' = rows.set(w, rows.get(w).union(Set(i))),
        clock' = clock.set(w, hi(clock.get(w), x.proposedC)),
      },
      workload' = workload, wall' = wall, ddlPrep' = ddlPrep, ddlCommitted' = ddlCommitted,
    }
  }

  // Split Drain / 期限切れ / 失敗時の後片付け (W.resolveSingleWriter):
  //   未確定なら ended = "abort" を W の SQLite に永続化して intent を消す。確定済みなら無害。
  action resolveSingleWriter(i: int): bool = {
    val x = tx.get(i)
    all {
      workload == "drain",
      isSw(i),
      x.prep > 0,
      x.ended == "none",
      tx' = tx.set(i, { ...x, ended: "abort", everAborted: true }),
      workload' = workload, rows' = rows, wall' = wall, clock' = clock, ddlPrep' = ddlPrep, ddlCommitted' = ddlCommitted,
    }
  }

  // drain 負荷でのみ実行: R1 に非オンライン DDL の予約 (next_epoch IS NOT NULL) を置き、後に確定する。
  action startOfflineDdl: bool = {
    val p = issue(1)
    all {
      workload == "drain",
      ddlPrep == 0,
      ddlPrep' = p,
      clock' = clock.set(1, p),
      workload' = workload, tx' = tx, rows' = rows, wall' = wall, ddlCommitted' = ddlCommitted,
    }
  }
  action finishOfflineDdl: bool = all {
    workload == "drain",
    ddlPrep > 0,
    not(ddlCommitted),
    ddlCommitted' = true,
    workload' = workload, tx' = tx, rows' = rows, wall' = wall, clock' = clock, ddlPrep' = ddlPrep,
  }

  action step = any {
    startOfflineDdl,
    finishOfflineDdl,
    nondet i = everyone.oneOf()
    nondet r = regions.oneOf()
    read(i, r),
    nondet i = ids.oneOf()
    any {
      localCommit(i),
      prepareSingleWriter(i),
      validateReadFence(i),
      commitSingleWriter(i),
      resolveSingleWriter(i),
    },
  }

  // ---- 不変条件 ----

  def replay(r, bound) = {
    val a = if (writes(1, r) and tx.get(1).c > 0 and tx.get(1).c <= bound) tx.get(1).c else 0
    val b = if (writes(2, r) and tx.get(2).c > 0 and tx.get(2).c <= bound) tx.get(2).c else 0
    if (a + b == 0) 0 else if (a > b) 1 else 2
  }

  def agrees(i, bound) = regions.forall(r =>
    val readingDisjointKey = workload == "disjoint" and i == 2 and r == 1
    tx.get(i).seen.get(r) == unread or readingDisjointKey or tx.get(i).seen.get(r) == replay(r, bound))

  // I2: 全確定取引が c 順の逐次履歴に一致し、c > prep_ts を厳守し、読取専用取引 T3 も同じスナップショットを見る。
  // 同一キーに競合する 2 取引 (skew) は同時刻で確定してはならない (disjoint は R1:k1 と R1:k2 が無関係な別キーなので並行同時刻でも可換)。
  val serializable = and {
    ids.forall(i => {
      val x = tx.get(i)
      x.c == 0 or and {
        x.c > x.start,
        not(isSw(i)) or x.c > x.prep,
        agrees(i, x.c - 1),
      }
    }),
    tx.get(1).c == 0 or tx.get(1).c != tx.get(2).c or workload == "disjoint" or parts(1).intersect(parts(2)) == Set(),
    agrees(3, tx.get(3).start),
  }

  // I2: 先に OK を返した取引と共通の Region に触れた後続取引の確定時刻は必ず後になる。
  val strictExternalOrder = everyone.forall(i => {
    val x = tx.get(i)
    x.prior.forall(j =>
      x.c == 0 or x.c > tx.get(j).c or parts(i).intersect(parts(j)) == Set()
    )
  })

  // I2: 確定結果 (c / rows / ended) に食い違いがない (abort 済み取引が後着 commitSingleWriter で確定しない)。
  val atomicOutcome = ids.forall(i => {
    val x = tx.get(i)
    val w = writeReg(i)
    and {
      not(x.c > 0 and (x.ended == "abort" or x.everAborted)),
      w == 0 or (rows.get(w).contains(i) == (x.c > 0)),
      not(x.ok) or (x.c > 0 and x.ended == "commit"),
    }
  })

  // I4: R_i 上で prep_ts < proposedC の非オンライン DDL 予約が未決のまま柵を通過しない。
  val ddlFenceSafe = ids.forall(i => {
    val x = tx.get(i)
    not(x.validated) or ddlPrep == 0 or x.proposedC <= ddlPrep or ddlCommitted or x.ddlChecked
  })

  // I2 (活性, Bundle B P1-2): 交差する Single-Writer 取引どうしが互いの intent を待ち合う閉路を作らない。
  val noWaitCycle = not(tx.get(1).waitingOn == 2 and tx.get(2).waitingOn == 1)

  val safe = and { serializable, strictExternalOrder, atomicOutcome, ddlFenceSafe, noWaitCycle }

  // 到達可能性 witness
  val noSwCommit = not(workload == "skew" and tx.get(1).ok and tx.get(1).retried)
  val noSwAbortRace = not(workload == "drain" and tx.get(1).ended == "abort" and tx.get(1).state == "aborted")
  val noDisjointStrict = not(workload == "disjoint" and tx.get(1).ok and tx.get(2).ok and tx.get(2).prior.contains(1) and tx.get(2).c > tx.get(1).c)
}

module q2b_single_writer_fence {
  import q2b_protocol(fault = "none").*

  run happySwTest = setup("skew")
    .then(read(1, 1))
    .then(prepareSingleWriter(1))
    .then(validateReadFence(1))
    .then(commitSingleWriter(1))
    .then(commitSingleWriter(1)) // 応答喪失後の冪等再送
    .then(read(3, 1)).then(read(3, 2))
    .expect(safe and not(noSwCommit) and tx.get(3).seen == Map(1 -> 0, 2 -> 1))

  run disjointOrderTest = setup("disjoint")
    .then(read(1, 1)).then(localCommit(1))
    .then(read(2, 2)).then(read(2, 1))
    .then(prepareSingleWriter(2))
    .then(validateReadFence(2))
    .then(commitSingleWriter(2))
    .expect(safe and not(noDisjointStrict))

  run drainAbortTest = setup("drain")
    .then(read(1, 1))
    .then(prepareSingleWriter(1))
    .then(validateReadFence(1))
    .then(resolveSingleWriter(1))
    .then(commitSingleWriter(1))
    .expect(safe and not(noSwAbortRace))
}

module q2b_red_sw_commit_at_prep_ts { import q2b_protocol(fault = "commitAtPrepTs").* }
module q2b_red_sw_validate_ignores_intent { import q2b_protocol(fault = "validateIgnoresIntent").* }
module q2b_red_sw_validate_skips_clock { import q2b_protocol(fault = "validateSkipsClock").* }
module q2b_red_sw_ignores_observed_clock { import q2b_protocol(fault = "ignoresObservedClock").* }
module q2b_red_sw_commit_after_abort { import q2b_protocol(fault = "commitAfterAbort").* }
module q2b_red_sw_refresh_ignores_ddl_fence { import q2b_protocol(fault = "refreshIgnoresDdlFence").* }
module q2b_red_sw_wait_cycle { import q2b_protocol(fault = "swWaitCycle").* }
